use anyhow::Context;
use io_uring::{opcode, squeue, types};
use libublk::io::{BufDesc, BufDescList, UblkDev, UblkIOCtx, UblkQueue};
use libublk::ops::{self, TgtFd};
use libublk::{ctrl::UblkCtrl, helpers::IoBuf, ShmemBufs, UblkError};
use log::trace;
use serde::{Deserialize, Serialize};
use std::os::unix::io::AsRawFd;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;

#[derive(clap::Args, Debug)]
pub struct LoopArgs {
    #[command(flatten)]
    pub gen_arg: super::args::GenAddArgs,

    /// backing file of ublk target
    #[clap(long, short = 'f')]
    pub file: PathBuf,

    /// buffered io is applied for backing file of ublk target, default is direct IO
    #[clap(long, default_value_t = false)]
    pub buffered_io: bool,

    /// use async_await
    #[clap(long, short = 'a', default_value_t = false)]
    pub async_await: bool,

    /// disable discard
    #[clap(long, default_value_t = false)]
    pub no_discard: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct LoJson {
    back_file_path: String,
    direct_io: i32,
    async_await: bool,
    no_discard: bool,
}

struct LoopTgt {
    pub json: LoJson,
    pub back_file: std::fs::File,
}

impl LoopTgt {
    pub fn new(json: LoJson, back_file: std::fs::File) -> Self {
        Self { json, back_file }
    }
}

fn __lo_prep_submit_io_cmd(iod: &libublk::sys::ublksrv_io_desc) -> i32 {
    let op = iod.op_flags & 0xff;

    match op {
        libublk::sys::UBLK_IO_OP_FLUSH
        | libublk::sys::UBLK_IO_OP_READ
        | libublk::sys::UBLK_IO_OP_WRITE
        | libublk::sys::UBLK_IO_OP_DISCARD
        | libublk::sys::UBLK_IO_OP_WRITE_ZEROES => 0,
        _ => -libc::EINVAL,
    }
}

fn lo_fallocate_mode(ublk_op: u32, flags: u32) -> i32 {
    /* follow logic of linux kernel loop */
    libc::FALLOC_FL_KEEP_SIZE
        | if ublk_op == libublk::sys::UBLK_IO_OP_DISCARD {
            libc::FALLOC_FL_PUNCH_HOLE
        } else if ublk_op == libublk::sys::UBLK_IO_OP_WRITE_ZEROES {
            if (flags & libublk::sys::UBLK_IO_F_NOUNMAP) != 0 {
                libc::FALLOC_FL_ZERO_RANGE
            } else {
                libc::FALLOC_FL_PUNCH_HOLE
            }
        } else {
            libc::FALLOC_FL_ZERO_RANGE
        }
}

fn lo_make_discard_sqe(op: u32, flags: u32, off: u64, bytes: u32) -> io_uring::squeue::Entry {
    let mode = lo_fallocate_mode(op, flags);

    opcode::Fallocate::new(types::Fixed(1), bytes as u64)
        .offset(off)
        .mode(mode)
        .build()
        .flags(squeue::Flags::FIXED_FILE)
}

/// RWF_DSYNC when this request is a FUA write, else 0.
#[inline]
fn lo_write_rw_flags(iod: &libublk::sys::ublksrv_io_desc) -> i32 {
    if (iod.op_flags & 0xff) == libublk::sys::UBLK_IO_OP_WRITE
        && (iod.op_flags & libublk::sys::UBLK_IO_F_FUA) != 0
    {
        libc::RWF_DSYNC as i32
    } else {
        0
    }
}

fn __lo_make_io_sqe_zc(
    iod: &libublk::sys::ublksrv_io_desc,
    buf_index: u16,
) -> io_uring::squeue::Entry {
    let op = iod.op_flags & 0xff;
    let off = iod.start_sector << 9;
    let bytes = iod.nr_sectors << 9;

    match op {
        libublk::sys::UBLK_IO_OP_FLUSH => opcode::Fsync::new(types::Fixed(1))
            .build()
            .flags(squeue::Flags::FIXED_FILE),
        libublk::sys::UBLK_IO_OP_READ => {
            opcode::ReadFixed::new(types::Fixed(1), std::ptr::null_mut(), bytes, buf_index)
                .offset(off)
                .build()
                .flags(squeue::Flags::FIXED_FILE)
        }
        libublk::sys::UBLK_IO_OP_WRITE => {
            opcode::WriteFixed::new(types::Fixed(1), std::ptr::null(), bytes, buf_index)
                .offset(off)
                .rw_flags(lo_write_rw_flags(iod))
                .build()
                .flags(squeue::Flags::FIXED_FILE)
        }
        libublk::sys::UBLK_IO_OP_DISCARD | libublk::sys::UBLK_IO_OP_WRITE_ZEROES => {
            lo_make_discard_sqe(op, iod.op_flags >> 8, off, bytes)
        }
        _ => panic!(),
    }
}

fn __lo_make_io_sqe(
    iod: &libublk::sys::ublksrv_io_desc,
    buf_addr: *mut u8,
) -> io_uring::squeue::Entry {
    let op = iod.op_flags & 0xff;
    let off = iod.start_sector << 9;
    let bytes = iod.nr_sectors << 9;

    match op {
        libublk::sys::UBLK_IO_OP_FLUSH => opcode::Fsync::new(types::Fixed(1)).build(),
        libublk::sys::UBLK_IO_OP_READ => opcode::Read::new(types::Fixed(1), buf_addr, bytes)
            .offset(off)
            .build(),
        libublk::sys::UBLK_IO_OP_WRITE => opcode::Write::new(types::Fixed(1), buf_addr, bytes)
            .offset(off)
            .rw_flags(lo_write_rw_flags(iod))
            .build(),
        libublk::sys::UBLK_IO_OP_DISCARD | libublk::sys::UBLK_IO_OP_WRITE_ZEROES => {
            lo_make_discard_sqe(op, iod.op_flags >> 8, off, bytes)
        }
        _ => panic!(),
    }
}

/// Where a request's data lives, in the order the driver dictates: a
/// request matched to a registered shared buffer is served from that
/// mapping (the kernel copied nothing), otherwise from this tag's own
/// buffer, or -- `None`, zero-copy mode -- from the ublk-registered fixed
/// buffer. A match to a buffer this device does not hold is `EINVAL`.
#[inline]
fn lo_io_buf(
    iod: &libublk::sys::ublksrv_io_desc,
    buf: Option<&[u8]>,
    shmem: &ShmemBufs,
) -> Result<Option<*mut u8>, i32> {
    if let Some(p) = shmem.resolve(iod) {
        return Ok(Some(p));
    }
    if iod.op_flags & libublk::sys::UBLK_IO_F_SHMEM_ZC != 0 {
        return Err(-libc::EINVAL);
    }
    Ok(buf.map(|b| b.as_ptr() as *mut u8))
}

async fn lo_handle_io_cmd_async(
    q: &UblkQueue,
    tag: u16,
    buf: Option<&[u8]>,
    shmem: &ShmemBufs,
) -> i32 {
    /// The backing file registered at fixed-file index 1 by lo_init_tgt()
    const BACK_FILE: TgtFd = TgtFd::Fixed(1);

    let iod = q.get_iod(tag);
    let res = __lo_prep_submit_io_cmd(iod);
    if res < 0 {
        return res;
    }
    let data = match lo_io_buf(iod, buf, shmem) {
        Ok(data) => data,
        Err(e) => return e,
    };

    let op = iod.op_flags & 0xff;
    let off = iod.start_sector << 9;
    let bytes = iod.nr_sectors << 9;

    for _ in 0..4 {
        // SAFETY: the queue-slot buffer, the registered shared mapping,
        // or the fixed-buffer slot for zero copy outlives the await below.
        let f = match op {
            libublk::sys::UBLK_IO_OP_FLUSH => ops::fsync(BACK_FILE, false),
            libublk::sys::UBLK_IO_OP_READ => match data {
                Some(p) => unsafe { ops::read_at_raw(BACK_FILE, p, bytes, off) },
                None => unsafe { ops::read_at_fixed(BACK_FILE, tag, 0, bytes, off) },
            },
            // Writes go through the same SQE builders as the sync path:
            // a FUA write needs RWF_DSYNC, which ops::write_at_* cannot
            // carry.
            libublk::sys::UBLK_IO_OP_WRITE => {
                let sqe = match data {
                    Some(p) => __lo_make_io_sqe(iod, p),
                    None => __lo_make_io_sqe_zc(iod, tag),
                };
                unsafe { ops::submit_sqe(sqe) }
            }
            libublk::sys::UBLK_IO_OP_DISCARD | libublk::sys::UBLK_IO_OP_WRITE_ZEROES => {
                ops::fallocate(
                    BACK_FILE,
                    lo_fallocate_mode(op, iod.op_flags >> 8),
                    off,
                    bytes as u64,
                )
            }
            _ => return -libc::EINVAL,
        };
        let res = match f {
            Ok(f) => f.await,
            Err(e) => e.errno(),
        };
        if res != -(libc::EAGAIN) {
            return res;
        }
    }

    -libc::EAGAIN
}

fn lo_init_tgt(dev: &mut UblkDev, lo: &LoopTgt, opt: Option<LoopArgs>) -> Result<(), UblkError> {
    trace!("loop: init_tgt {}", dev.dev_info().dev_id);
    let info = *dev.dev_info();

    if lo.json.direct_io != 0 {
        unsafe {
            libc::fcntl(lo.back_file.as_raw_fd(), libc::F_SETFL, libc::O_DIRECT);
        }
    }

    let tgt = &mut dev.tgt;
    tgt.add_fd(lo.back_file.as_raw_fd())?;

    let sz = crate::ublk_file_size(&lo.back_file).map_err(|_| UblkError::OtherError(-libc::EIO))?;
    // Write-back cache with FUA passthrough: a REQ_FUA write reaches the
    // handlers as UBLK_IO_F_FUA and is issued RWF_DSYNC on the backing
    // file (same mapping as ublksrv's loop target); without the attr the
    // block layer emulates every FUA write as write-then-FLUSH, costing
    // an extra round trip per durable write.
    let attrs = libublk::sys::UBLK_ATTR_VOLATILE_CACHE | libublk::sys::UBLK_ATTR_FUA;

    tgt.dev_size = sz.0;
    //todo: figure out correct block size
    tgt.params = libublk::sys::ublk_params {
        types: libublk::sys::UBLK_PARAM_TYPE_BASIC
            | if !lo.json.no_discard {
                libublk::sys::UBLK_PARAM_TYPE_DISCARD
            } else {
                0
            },
        basic: libublk::sys::ublk_param_basic {
            attrs,
            logical_bs_shift: sz.1,
            physical_bs_shift: sz.2,
            io_opt_shift: sz.2,
            io_min_shift: sz.1,
            max_sectors: info.max_io_buf_bytes >> 9,
            dev_sectors: tgt.dev_size >> 9,
            ..Default::default()
        },

        discard: libublk::sys::ublk_param_discard {
            discard_granularity: (sz.2 as u32) << 9,
            max_discard_sectors: 1 << 30 >> 9,
            max_write_zeroes_sectors: 1 << 30 >> 9,
            max_discard_segments: 1,
            ..Default::default()
        },
        ..Default::default()
    };

    if let Some(o) = opt {
        o.gen_arg.apply_block_size(dev);
        o.gen_arg.apply_read_only(dev);
    }

    let val = serde_json::json!({"loop": &lo.json });
    dev.set_target_json(val);

    Ok(())
}

#[inline]
fn __lo_handle_io_cmd_sync(
    q: &UblkQueue,
    tag: u16,
    i: &UblkIOCtx,
    buf_desc: BufDesc,
    buf: Option<&[u8]>,
    shmem: &ShmemBufs,
) -> Result<(), UblkError> {
    let iod = q.get_iod(tag);
    let op = iod.op_flags & 0xff;
    let data = UblkIOCtx::build_user_data(tag, op, 0, true);
    if i.is_tgt_io() {
        let user_data = i.user_data();
        let res = i.result();
        let cqe_tag = UblkIOCtx::user_data_to_tag(user_data);

        assert!(cqe_tag == tag);

        if res != -(libc::EAGAIN) {
            q.complete_io_cmd_unified(tag, buf_desc, res)?;
            return Ok(());
        }
    }

    let res = __lo_prep_submit_io_cmd(iod);
    if res < 0 {
        q.complete_io_cmd_unified(tag, buf_desc, res)?;
        return Ok(());
    }
    let sqe = match lo_io_buf(iod, buf, shmem) {
        Ok(Some(p)) => __lo_make_io_sqe(iod, p),
        Ok(None) => __lo_make_io_sqe_zc(iod, tag),
        Err(e) => {
            q.complete_io_cmd_unified(tag, buf_desc, e)?;
            return Ok(());
        }
    };
    // SAFETY: the SQE references this tag's queue-slot buffer, the
    // registered shared mapping, or the fixed-buffer slot for zero copy,
    // all of which outlive its CQE.
    unsafe { q.ublk_submit_sqe_sync(sqe, data) }?;
    Ok(())
}

fn lo_handle_io_cmd_sync(
    q: &UblkQueue,
    tag: u16,
    i: &UblkIOCtx,
    buf: Option<&[u8]>,
    shmem: &ShmemBufs,
) -> Result<(), UblkError> {
    let buf_desc = match buf {
        Some(slice) => BufDesc::Slice(slice),
        None => BufDesc::Slice(&[]),
    };
    __lo_handle_io_cmd_sync(q, tag, i, buf_desc, buf, shmem)
}

fn q_sync_fn_zc(qid: u16, dev: &Arc<UblkDev>, shmem: Arc<ShmemBufs>) -> Result<(), UblkError> {
    let auto_buf_reg_list_rc = Rc::new(
        (0..dev.dev_info().queue_depth)
            .map(|tag| libublk::sys::ublk_auto_buf_reg {
                index: tag,
                flags: libublk::sys::UBLK_AUTO_BUF_REG_FALLBACK as u8,
                ..Default::default()
            })
            .collect::<Vec<_>>(),
    );

    let auto_buf_reg_list = auto_buf_reg_list_rc.clone();
    let lo_io_handler = move |q: &UblkQueue, tag: u16, io: &UblkIOCtx| {
        let buf_desc = BufDesc::AutoReg(auto_buf_reg_list[tag as usize]);
        if let Err(e) = __lo_handle_io_cmd_sync(q, tag, io, buf_desc, None, &shmem) {
            log::error!("handle_io_cmd failed {}/{}: {}", qid, tag, e);
        }
    };

    UblkQueue::new(qid, dev)?
        .submit_fetch_commands_unified(BufDescList::AutoRegs(&auto_buf_reg_list_rc))?
        .wait_and_handle_io(lo_io_handler);
    Ok(())
}

fn q_sync_fn_buf(qid: u16, dev: &Arc<UblkDev>, shmem: Arc<ShmemBufs>) -> Result<(), UblkError> {
    let bufs_rc = Rc::new(dev.alloc_queue_io_bufs());
    let bufs = bufs_rc.clone();
    let lo_io_handler = move |q: &UblkQueue, tag: u16, io: &UblkIOCtx| {
        let bufs = bufs.clone();
        let buf_slice = &*bufs[tag as usize];
        if let Err(e) = lo_handle_io_cmd_sync(q, tag, io, Some(buf_slice), &shmem) {
            log::error!("handle_io_cmd failed {}/{}: {}", qid, tag, e);
        }
    };

    UblkQueue::new(qid, dev)?
        .submit_fetch_commands_unified(BufDescList::Slices(Some(&bufs_rc)))?
        .wait_and_handle_io(lo_io_handler);
    Ok(())
}

fn q_sync_fn(qid: u16, dev: &Arc<UblkDev>, shmem: Arc<ShmemBufs>) -> Result<(), UblkError> {
    let flags = dev.dev_info().flags;
    if (flags & libublk::sys::UBLK_F_AUTO_BUF_REG as u64) != 0 {
        q_sync_fn_zc(qid, dev, shmem)
    } else {
        q_sync_fn_buf(qid, dev, shmem)
    }
}

#[inline]
async fn __handle_queue_tag_async(
    q: Rc<UblkQueue>,
    tag: u16,
    buf: Option<&IoBuf<u8>>,
    shmem: &ShmemBufs,
) -> Result<(), UblkError> {
    let auto_buf_reg = libublk::sys::ublk_auto_buf_reg {
        index: tag,
        flags: libublk::sys::UBLK_AUTO_BUF_REG_FALLBACK as u8,
        ..Default::default()
    };
    let (buf_desc, buf_ref) = match buf {
        Some(io_buf) => (BufDesc::Slice(io_buf.as_slice()), Some(io_buf.as_slice())),
        _ => (BufDesc::AutoReg(auto_buf_reg), None),
    };

    // Submit initial prep command
    q.submit_io_prep_cmd(tag, buf_desc.clone()).await?;

    loop {
        let res = lo_handle_io_cmd_async(&q, tag, buf_ref, shmem).await;
        q.submit_io_commit_cmd(tag, buf_desc.clone(), res).await?;
    }
}

async fn handle_queue_tag_async(
    q: Rc<UblkQueue>,
    tag: u16,
    shmem: Arc<ShmemBufs>,
) -> Result<(), UblkError> {
    if q.support_auto_buf_zc() {
        __handle_queue_tag_async(q, tag, None, &shmem).await
    } else {
        let buf = IoBuf::<u8>::new(q.dev().dev_info().max_io_buf_bytes as usize);

        __handle_queue_tag_async(q, tag, Some(&buf), &shmem).await
    }
}

fn q_a_fn(qid: u16, dev: &Arc<UblkDev>, shmem: Arc<ShmemBufs>) -> Result<(), UblkError> {
    crate::Rt::run_io_tasks(dev, qid, move |q, tag| {
        handle_queue_tag_async(q, tag, shmem.clone())
    })
}

pub(crate) fn ublk_add_loop(
    ctrl: UblkCtrl,
    opt: Option<LoopArgs>,
    comm_rc: &Arc<crate::DevIdComm>,
) -> anyhow::Result<i32> {
    let (file, dio, ro, aa, no_discard) = if let Some(ref o) = opt {
        (
            o.gen_arg.build_abs_path(o.file.clone()),
            !o.buffered_io,
            o.gen_arg.read_only,
            o.async_await,
            o.no_discard,
        )
    } else {
        let mut p: libublk::sys::ublk_params = Default::default();
        ctrl.get_params(&mut p)?;

        let val = ctrl
            .get_target_data_from_json()
            .ok_or_else(|| anyhow::anyhow!("not get json data"))?;
        let lo = &val["loop"];
        let tgt_data: LoJson =
            serde_json::from_value(lo.clone()).map_err(|e| anyhow::anyhow!(e))?;

        (
            PathBuf::from(tgt_data.back_file_path.as_str()),
            tgt_data.direct_io != 0,
            (p.basic.attrs & libublk::sys::UBLK_ATTR_READ_ONLY) != 0,
            tgt_data.async_await,
            tgt_data.no_discard,
        )
    };

    let file_path = format!("{}", file.as_path().display());
    let json = LoJson {
        back_file_path: file_path,
        direct_io: dio.into(),
        async_await: aa,
        no_discard,
    };
    let lo = LoopTgt::new(
        json,
        std::fs::OpenOptions::new()
            .read(true)
            .write(!ro)
            .open(&file)
            .with_context(|| format!("failed to open backing file {:?}", file))?,
    );

    if (ctrl.dev_info().flags & (libublk::sys::UBLK_F_USER_COPY as u64)) != 0 {
        return Err(anyhow::anyhow!("loop doesn't support user copy"));
    }

    let shmem = crate::shmem::Shmem::new(&ctrl, opt.as_ref().map(|o| &o.gen_arg))?;
    let shmem_bufs = shmem.bufs.clone();

    let comm = comm_rc.clone();
    match ctrl.run_target(
        |dev: &mut UblkDev| {
            lo_init_tgt(dev, &lo, opt)?;
            shmem.save_json(dev);
            Ok(())
        },
        move |qid, dev: &Arc<UblkDev>| {
            let shmem = shmem_bufs.clone();
            let result = if lo.json.async_await {
                q_a_fn(qid, dev, shmem)
            } else {
                q_sync_fn(qid, dev, shmem)
            };
            if let Err(e) = result {
                log::error!("Queue handler failed for queue {}: {}", qid, e);
            }
        },
        move |ctrl: &UblkCtrl| {
            if let Err(e) = comm.send_dev_id(ctrl.dev_info().dev_id) {
                log::error!("Failed to send device ID: {}", e);
            }
        },
    ) {
        Ok(_) => {}
        Err(e) => log::error!("Failed to run target: {}", e),
    };
    Ok(0)
}
