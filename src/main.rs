use clap::Parser;
use clap::ValueEnum;
use std::sync::Arc;
use std::sync::atomic;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::unix::pipe;
#[allow(unused_imports)]
use tracing::{debug, error, info, trace, warn};

#[derive(Debug, Clone, PartialEq, ValueEnum)]
enum RuntimeMode {
    A,
    B,
}

#[derive(Parser, Debug)]
#[command(name = "tokio-io-perf-test", version = "0.1.0")]
struct Args {
    #[arg(short = 'm', long = "mode", value_name = "a|b", default_value = "a")]
    mode: RuntimeMode,
    #[arg(short = 't', long = "threads", value_name = "nr", default_value_t = 1)]
    threads: usize,
    #[arg(short = 'j', long = "jobs", value_name = "nr", default_value_t = 192)]
    jobs: usize,
    #[arg(short = 'd', long = "duration", value_name = "s", default_value_t = 10)]
    duration_s: usize,
}

struct Stats {
    pipes: atomic::AtomicU64,
    msgs: atomic::AtomicU64,
}

impl Stats {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            pipes: atomic::AtomicU64::new(0),
            msgs: atomic::AtomicU64::new(0),
        })
    }

    fn pipes_inc(&self) {
        self.pipes.fetch_add(1, atomic::Ordering::SeqCst);
    }

    fn pipes_get(&self) -> u64 {
        self.pipes.load(atomic::Ordering::SeqCst)
    }

    fn msgs_inc(&self) {
        self.msgs.fetch_add(1, atomic::Ordering::SeqCst);
    }

    fn msgs_get(&self) -> u64 {
        self.msgs.swap(0, atomic::Ordering::AcqRel)
    }

    fn run(self: Arc<Self>, args: Args, stop: Arc<atomic::AtomicBool>) -> Result<(), String> {
        let mut total = 0.0;
        let mut seconds = 0.0;

        while !stop.load(atomic::Ordering::Relaxed) {
            std::thread::sleep(tokio::time::Duration::from_millis(1000));

            let fds = self.pipes_get() * 2; /* each pipe is 2 fds */
            let msgs = self.msgs_get() as f64 / 1000.0;

            total += msgs;
            seconds += 1.0;

            info!("{fds} fds, {msgs:.1}k msgs/s");

            if seconds >= args.duration_s as f64 {
                stop.store(true, atomic::Ordering::Relaxed);
                break;
            }
        }

        info!(
            "result: mode {:?}, {} thr, avg {:.1}k msgs/s",
            args.mode,
            args.threads,
            total / seconds
        );

        Ok(())
    }
}

async fn pipe_io(
    mut tx: pipe::Sender,
    mut rx: pipe::Receiver,
    stop: Arc<atomic::AtomicBool>,
    stats: Arc<Stats>,
) {
    let mut buf = vec![0u8; 64];

    let _ = tx.write_all(b"token").await;

    while !stop.load(atomic::Ordering::Relaxed) {
        let _ = rx.read(&mut buf).await;
        let _ = tx.write_all(&buf).await;
        stats.msgs_inc();
    }
}

async fn spawn_io_jobs(
    offs: usize,
    jobs: usize,
    stop: Arc<atomic::AtomicBool>,
    stats: Arc<Stats>,
) -> Result<(), String> {
    let mut set = tokio::task::JoinSet::new();

    debug!("spawn_io_jobs(): offs {offs}, jobs {jobs}");

    for id in offs..(offs + jobs) {
        debug!("job id {id}");

        let (tx_a, rx_a) = match pipe::pipe() {
            Ok(pipe) => pipe,
            Err(err) => {
                stop.store(true, atomic::Ordering::Relaxed);
                return Err(format!("pipe() failed: {err}"));
            }
        };
        stats.pipes_inc();

        let (tx_b, rx_b) = match pipe::pipe() {
            Ok(pipe) => pipe,
            Err(err) => {
                stop.store(true, atomic::Ordering::Relaxed);
                return Err(format!("pipe() failed: {err}"));
            }
        };
        stats.pipes_inc();

        let stop_ = stop.clone();
        let stats_ = stats.clone();
        set.spawn(async move {
            pipe_io(tx_a, rx_b, stop_, stats_).await;
        });

        let stop_ = stop.clone();
        let stats_ = stats.clone();
        set.spawn(async move {
            pipe_io(tx_b, rx_a, stop_, stats_).await;
        });
    }

    while let Some(res) = set.join_next().await {
        match res {
            Ok(()) => {}
            Err(err) => {
                error!("join error: {err}");
            }
        }
    }

    Ok(())
}

fn main() {
    tracing_subscriber::fmt::init();

    let args = Args::parse();

    info!("{args:#?}");

    if args.jobs < args.threads {
        error!("--jobs should be higher than --threads");
        std::process::exit(1);
    }

    let stop = Arc::new(atomic::AtomicBool::new(false));

    let stop_ = stop.clone();
    ctrlc::set_handler(move || {
        warn!("SIGINT");
        stop_.store(true, atomic::Ordering::Relaxed);
    })
    .unwrap_or_else(|e| panic!("{e}"));

    let stats = Stats::new();

    let mut threads = vec![];

    match args.mode {
        RuntimeMode::A => {
            /*
             * Single tokio runtime with multiple worker threads
             */

            let jobs = args.jobs;
            let offs = 0;
            let stop = stop.clone();
            let stats = stats.clone();

            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(args.threads)
                .enable_all()
                .build()
                .unwrap_or_else(|e| panic!("runtime builder: {e}"));

            threads.push(std::thread::spawn(move || -> Result<(), String> {
                runtime.block_on(spawn_io_jobs(offs, jobs, stop, stats))
            }));
        }
        RuntimeMode::B => {
            /*
             * Multiple tokio runtimes with single worker thread
             */

            let chunk_size = args.jobs.div_ceil(args.threads);

            for t in 0..args.threads {
                let offs = t * chunk_size;
                let oend = ((t + 1) * chunk_size).min(args.jobs);

                if oend < offs {
                    break;
                }

                let jobs = oend - offs;

                let stop = stop.clone();
                let stats = stats.clone();

                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_all()
                    .build()
                    .unwrap_or_else(|e| panic!("runtime builder: {e}"));

                threads.push(std::thread::spawn(move || -> Result<(), String> {
                    runtime.block_on(spawn_io_jobs(offs, jobs, stop, stats))
                }));
            }
        }
    }

    /* stats thread */
    threads.push(std::thread::spawn(move || -> Result<(), String> {
        stats.run(args, stop)
    }));

    let mut code = 0;

    for thread in threads {
        match thread.join() {
            Ok(val) => match val {
                Ok(_) => {}
                Err(err) => {
                    error!("error: {err}");
                    code = 1;
                }
            },
            Err(err) => {
                error!("{err:#?}");
            }
        }
    }

    std::process::exit(code);
}
