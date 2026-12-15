use anyhow::{Context, ensure};
use clap::{Args, Parser, Subcommand, ValueEnum};
use near_parameters::RuntimeConfigStore;
use near_parameters::vm::{Config, VMKind};
use near_primitives_core::version::PROTOCOL_VERSION;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const MIB: u64 = 1024 * 1024;
const STACK_SIZE: usize = 8 * 1024 * 1024;
const MANIFEST_HEADER: &str = "sha256\tbyte_length\trelative_blob_path\tcohort";

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Benchmark each module of a sealed corpus, with one fresh process per hash.
    Manifest(Run),
    #[command(hide = true)]
    Worker(Worker),
}

#[derive(Args)]
struct Run {
    #[arg(long)]
    manifest: PathBuf,
    #[arg(long)]
    corpus_root: PathBuf,
    /// Output JSONL file. An existing matching run resumes after its last result.
    #[arg(long)]
    results: PathBuf,
    #[command(flatten)]
    compiler: Compiler,
    /// Per-module worker deadline, including input verification and engine setup.
    #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u64).range(1..))]
    timeout_secs: u64,
    /// Optional build provenance JSON (commit, lockfile digest, Wasmtime revision, build flags).
    #[arg(long)]
    build_info: Option<PathBuf>,
}

#[derive(Args, Serialize)]
struct Compiler {
    /// Select the engine independently of protocol settings, for apples-to-apples comparisons.
    #[arg(long, value_enum)]
    wasmtime: Version,
    #[arg(long, default_value_t = PROTOCOL_VERSION)]
    protocol_version: u32,
    #[arg(long, default_value_t = 6, value_parser = clap::value_parser!(u32).range(1..=64))]
    threads: u32,
    /// Virtual address-space ceiling per worker, not a resident memory limit.
    #[arg(long, default_value_t = 1024, value_parser = clap::value_parser!(u64).range(1..=1048576))]
    memory_limit_mib: u64,
}

#[derive(Clone, Copy, Serialize, ValueEnum)]
enum Version {
    #[value(name = "45")]
    V45,
    #[value(name = "48")]
    V48,
}

#[derive(Args)]
struct Worker {
    #[command(flatten)]
    compiler: Compiler,
    root: PathBuf,
    path: PathBuf,
    sha256: String,
    raw_bytes: u64,
}

#[derive(Debug)]
struct Module<'a> {
    sha256: &'a str,
    raw_bytes: u64,
    path: &'a Path,
    cohort: &'a str,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Ok,
    PrepareRejected,
    CompileRejected,
    Timeout,
    Crash,
    InfrastructureError,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Stage {
    #[default]
    Setup,
    Prepare,
    Compile,
}

#[derive(Debug, Deserialize, Serialize)]
struct Timing {
    wall_ns: u128,
    cpu_ns: u64,
}

#[derive(Default, Deserialize, Serialize)]
struct Measurement {
    stage: Stage,
    prepared_bytes: Option<usize>,
    artifact_bytes: Option<usize>,
    prepare: Option<Timing>,
    compile: Option<Timing>,
    compiler_peak_rss_bytes: Option<u64>,
    pre_compile_peak_rss_bytes: Option<u64>,
    status: Option<Status>,
    error: Option<String>,
}

pub(super) fn main() -> anyhow::Result<()> {
    match Cli::parse().command {
        Action::Manifest(args) => run(args),
        Action::Worker(args) => worker(args),
    }
}

fn parse_manifest(text: &str) -> anyhow::Result<Vec<Module<'_>>> {
    let mut lines = text.lines();
    ensure!(lines.next() == Some(MANIFEST_HEADER), "invalid modules.tsv header");
    let mut previous = "";
    lines
        .enumerate()
        .map(|(i, line)| {
            let parse = || {
                let mut columns = line.split('\t');
                let (Some(sha256), Some(bytes), Some(path), Some(cohort), None) = (
                    columns.next(),
                    columns.next(),
                    columns.next(),
                    columns.next(),
                    columns.next(),
                ) else {
                    anyhow::bail!("expected four tab-separated columns");
                };
                ensure!(
                    sha256.len() == 64
                        && sha256.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
                    "expected a lowercase SHA-256 digest"
                );
                ensure!(sha256 > previous, "hashes must be unique and sorted");
                let path = Path::new(path);
                ensure!(
                    !path.as_os_str().is_empty()
                        && path.components().all(|c| matches!(c, Component::Normal(_))),
                    "blob path must be corpus-relative without traversal"
                );
                ensure!(!cohort.is_empty(), "empty cohort");
                Ok(Module { sha256, raw_bytes: bytes.parse()?, path, cohort })
            };
            let module = parse().with_context(|| format!("modules.tsv line {}", i + 2))?;
            previous = module.sha256;
            Ok(module)
        })
        .collect()
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn wasm_config(protocol_version: u32) -> Config {
    let mut config = (*RuntimeConfigStore::new().get_config(protocol_version).wasm_config).clone();
    config.vm_kind = VMKind::Wasmtime;
    config
}

fn run(args: Run) -> anyhow::Result<()> {
    let manifest = fs::read_to_string(&args.manifest).context("reading modules.tsv")?;
    let modules = parse_manifest(&manifest)?;
    let root = args.corpus_root.canonicalize().context("resolving corpus root")?;
    ensure!(root.is_dir(), "corpus root must be a directory");
    check_address_space_limit(args.compiler.memory_limit_mib * MIB)?;
    let exe = Path::new("/proc/self/exe");
    let mut binary_hash = Sha256::new();
    io::copy(&mut File::open("/proc/self/exe")?, &mut binary_hash)?;
    let provenance: Option<Value> = args
        .build_info
        .as_ref()
        .map(|path| Ok::<_, anyhow::Error>(serde_json::from_reader(File::open(path)?)?))
        .transpose()
        .context("reading build provenance JSON")?;
    let cpuinfo = fs::read_to_string("/proc/cpuinfo")?;
    let process_status = fs::read_to_string("/proc/self/status")?;
    let compiler_config = serde_json::json!({
        "executable_sha256": format!("{:x}", binary_hash.finalize()),
        "vm_config_hash": format!("{:016x}", wasm_config(args.compiler.protocol_version).non_crypto_hash()),
        "compiler": args.compiler,
        "compiler_thread_stack_bytes": STACK_SIZE,
        "timeout_secs": args.timeout_secs,
        "target_arch": std::env::consts::ARCH,
        "target_os": std::env::consts::OS,
        "cpu_model": cpu_field(&cpuinfo, &["model name", "CPU part"]),
        "cpu_flags": cpu_field(&cpuinfo, &["flags", "Features"]),
        "cpus_allowed": cpu_field(&process_status, &["Cpus_allowed_list"]),
        "nearcore_revision": option_env!("NEAR_BENCH_REVISION"),
        "wasmtime_versions": option_env!("NEAR_BENCH_WASMTIME_VERSIONS")
            .map(|versions| versions.split(',').collect::<Vec<_>>()),
        "build_info": provenance,
    });
    let header = serde_json::json!({
        "type": "run",
        "schema_version": 1,
        "manifest_sha256": digest(manifest.as_bytes()),
        "module_count": modules.len(),
        "compiler_config_id": digest(&serde_json::to_vec(&compiler_config)?),
        "compiler_config": compiler_config,
    });
    let mut output = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&args.results)
        .context("opening results JSONL")?;
    output.try_lock().context("locking results JSONL (another run may be active)")?;
    let completed = resume(&mut output, &header, &modules)?;
    eprintln!("{completed}/{} modules already recorded", modules.len());
    for module in &modules[completed..] {
        // A supervisor failure is a run failure, not a terminal module result.
        // Leave the prefix intact so this module can be retried after the fix.
        let (measurement, usage) = supervise(exe, &root, module, &args)
            .with_context(|| format!("supervising worker for {}", module.sha256))?;
        let mut result = serde_json::to_value(measurement)?;
        result["type"] = "module".into();
        result["sha256"] = module.sha256.into();
        result["cohort"] = module.cohort.into();
        result["raw_bytes"] = module.raw_bytes.into();
        result["worker"] = serde_json::to_value(usage)?;
        append(&mut output, &result)?;
    }
    Ok(())
}

fn cpu_field<'a>(text: &'a str, keys: &[&str]) -> Option<&'a str> {
    text.lines()
        .filter_map(|line| line.split_once(':'))
        .find_map(|(key, value)| keys.contains(&key.trim()).then(|| value.trim()))
}

fn append(output: &mut File, row: &Value) -> anyhow::Result<()> {
    let mut line = serde_json::to_vec(row)?;
    line.push(b'\n');
    output.write_all(&line)?;
    output.sync_data()?;
    Ok(())
}

fn resume(output: &mut File, header: &Value, modules: &[Module<'_>]) -> anyhow::Result<usize> {
    let mut existing = Vec::new();
    output.read_to_end(&mut existing)?;
    // Ignore an interrupted append, but never skip a malformed complete record.
    let end = existing.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
    ensure!(existing.is_empty() || end > 0, "existing output has no complete run header");
    let mut completed = 0;
    if end > 0 {
        let mut lines = existing[..end - 1].split(|&b| b == b'\n');
        let line = lines.next().unwrap();
        ensure!(
            &serde_json::from_slice::<Value>(line)? == header,
            "run metadata does not match existing output"
        );
        for line in lines {
            let row: Value = serde_json::from_slice(line)?;
            let module = modules.get(completed).context("extra result beyond the manifest")?;
            ensure!(
                row["type"] == "module"
                    && row["sha256"] == module.sha256
                    && row["cohort"] == module.cohort
                    && row["raw_bytes"] == module.raw_bytes,
                "results are not a prefix of the manifest at module {}",
                completed + 1
            );
            serde_json::from_value::<Status>(row["status"].clone())
                .context("missing terminal status")?;
            completed += 1;
        }
    }
    if end < existing.len() {
        output.set_len(end as u64)?;
    }
    output.seek(SeekFrom::Start(end as u64))?;
    if end == 0 {
        append(output, header)?;
    }
    Ok(completed)
}

#[derive(Serialize)]
struct WorkerUsage {
    wall_ns: u128,
    cpu_ns: u64,
    peak_rss_bytes: Option<u64>,
}

#[derive(Default, Deserialize, Serialize)]
struct WorkerReport<T> {
    measurement: T,
    peak_rss_bytes: Option<u64>,
}

fn supervise(
    exe: &Path,
    root: &Path,
    module: &Module<'_>,
    args: &Run,
) -> anyhow::Result<(Measurement, WorkerUsage)> {
    let mut report = tempfile::tempfile().context("creating worker report file")?;
    let version = match args.compiler.wasmtime {
        Version::V45 => "45",
        Version::V48 => "48",
    };
    let mut command = Command::new(exe);
    command
        .env_clear()
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(report.try_clone()?)
        .stderr(Stdio::null())
        .arg("worker")
        .args(["--wasmtime", version])
        .args(["--protocol-version", &args.compiler.protocol_version.to_string()])
        .args(["--threads", &args.compiler.threads.to_string()])
        .args(["--memory-limit-mib", &args.compiler.memory_limit_mib.to_string()])
        .arg("--")
        .arg(root)
        .arg(module.path)
        .arg(module.sha256)
        .arg(module.raw_bytes.to_string());
    let parent = std::process::id() as libc::pid_t;
    // SAFETY: only async-signal-safe syscalls between fork and exec. Check for a
    // supervisor exit before prctl, as well as letting the kernel handle exits after it.
    unsafe {
        command.pre_exec(move || {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) != 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::getppid() != parent {
                return Err(io::Error::from_raw_os_error(libc::ECHILD));
            }
            Ok(())
        });
    }
    let start = Instant::now();
    let child = command.spawn().context("spawning compiler worker")?;
    let pid = child.id() as libc::pid_t;
    let timeout = Duration::from_secs(args.timeout_secs);
    let mut timed_out = false;
    let mut wait_status = 0;
    // SAFETY: rusage is a C struct of integers and integer structs, valid when zeroed.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    loop {
        // SAFETY: pid names our only child; pointers are valid for the output structs.
        let waited = unsafe { libc::wait4(pid, &mut wait_status, libc::WNOHANG, &mut usage) };
        if waited == pid {
            break;
        }
        if waited == -1 {
            let err = io::Error::last_os_error();
            if err.kind() != io::ErrorKind::Interrupted {
                return Err(err).context("waiting for compiler worker");
            }
        }
        if !timed_out && start.elapsed() >= timeout {
            // SAFETY: the PID cannot be reused until we reap the child above.
            if unsafe { libc::kill(pid, libc::SIGKILL) } == -1 {
                let err = io::Error::last_os_error();
                if err.raw_os_error() != Some(libc::ESRCH) {
                    return Err(err).context("killing timed-out worker");
                }
            }
            timed_out = true;
        }
        let poll_interval = Duration::from_millis(2);
        let sleep = if timed_out {
            poll_interval
        } else {
            poll_interval.min(timeout.saturating_sub(start.elapsed()))
        };
        std::thread::sleep(sleep);
    }
    let wall_ns = start.elapsed().as_nanos();
    let succeeded = libc::WIFEXITED(wait_status) && libc::WEXITSTATUS(wait_status) == 0;
    report.rewind()?;
    let mut bytes = Vec::new();
    report.take(64 * 1024).read_to_end(&mut bytes)?;
    let WorkerReport { mut measurement, peak_rss_bytes } =
        read_worker_report(&bytes).context("invalid worker report")?;
    let worker_usage = WorkerUsage { wall_ns, cpu_ns: cpu_ns(&usage), peak_rss_bytes };
    if timed_out {
        measurement.status = Some(Status::Timeout);
        measurement.error = Some(format!("worker exceeded {}s deadline", args.timeout_secs));
    } else if !succeeded {
        measurement.status = Some(Status::Crash);
        measurement.error = Some(if libc::WIFSIGNALED(wait_status) {
            format!("worker terminated by signal {}", libc::WTERMSIG(wait_status))
        } else {
            format!("worker exited with status {}", libc::WEXITSTATUS(wait_status))
        });
    } else if measurement.status.is_none() {
        measurement.status = Some(Status::InfrastructureError);
        measurement.error = Some("worker did not report a terminal result".into());
    }
    Ok((measurement, worker_usage))
}

fn read_worker_report(bytes: &[u8]) -> serde_json::Result<WorkerReport<Measurement>> {
    // A killed worker can leave a partial final record, even mid-UTF-8 character.
    // Only decode complete lines so the last reported stage survives a timeout.
    let mut report = WorkerReport::default();
    for line in bytes.split_inclusive(|&b| b == b'\n').filter(|line| line.ends_with(b"\n")) {
        report = serde_json::from_slice(line)?;
    }
    Ok(report)
}

fn cpu_ns(usage: &libc::rusage) -> u64 {
    let ns = |t: libc::timeval| t.tv_sec as u64 * 1_000_000_000 + t.tv_usec as u64 * 1000;
    ns(usage.ru_utime) + ns(usage.ru_stime)
}

fn process_usage() -> libc::rusage {
    // SAFETY: getrusage writes to the provided output struct on success.
    unsafe {
        let mut usage = std::mem::zeroed();
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &mut usage), 0);
        usage
    }
}

fn measure<T>(work: impl FnOnce() -> T) -> (T, Timing) {
    let cpu_start = cpu_ns(&process_usage());
    let start = Instant::now();
    let result = work();
    let wall_ns = start.elapsed().as_nanos();
    (result, Timing { wall_ns, cpu_ns: cpu_ns(&process_usage()) - cpu_start })
}

fn check_address_space_limit(requested: u64) -> anyhow::Result<()> {
    // SAFETY: rlimit is valid when zeroed.
    let mut limit = unsafe { std::mem::zeroed::<libc::rlimit>() };
    // SAFETY: getrlimit writes to a valid output struct.
    if unsafe { libc::getrlimit(libc::RLIMIT_AS, &mut limit) } != 0 {
        return Err(io::Error::last_os_error()).context("reading inherited address-space limit");
    }
    ensure!(
        u128::from(limit.rlim_cur) >= u128::from(requested),
        "inherited address-space limit ({} bytes) is below --memory-limit-mib ({} bytes)",
        limit.rlim_cur,
        requested
    );
    Ok(())
}

fn set_limits(memory_limit_mib: u64) -> io::Result<()> {
    for (resource, requested) in [(libc::RLIMIT_CORE, 0), (libc::RLIMIT_AS, memory_limit_mib * MIB)]
    {
        // SAFETY: both calls use a valid pointer to an initialized rlimit struct.
        unsafe {
            let mut limit = std::mem::zeroed::<libc::rlimit>();
            if libc::getrlimit(resource, &mut limit) != 0 {
                return Err(io::Error::last_os_error());
            }
            limit.rlim_cur =
                limit.rlim_cur.min(libc::rlim_t::try_from(requested).unwrap_or(libc::rlim_t::MAX));
            limit.rlim_max = limit.rlim_cur;
            if libc::setrlimit(resource, &limit) != 0 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    Ok(())
}

fn load(args: &Worker) -> anyhow::Result<Vec<u8>> {
    let path = args.root.join(&args.path).canonicalize()?;
    ensure!(path.starts_with(&args.root), "blob escapes corpus root");
    let meta = path.metadata()?;
    ensure!(meta.is_file(), "blob is not a regular file");
    ensure!(meta.len() == args.raw_bytes, "blob size does not match manifest");
    let mut raw = Vec::new();
    File::open(path)?.take(args.raw_bytes.saturating_add(1)).read_to_end(&mut raw)?;
    ensure!(raw.len() as u64 == args.raw_bytes, "blob size changed during read");
    ensure!(digest(&raw) == args.sha256, "blob digest does not match manifest");
    Ok(raw)
}

fn emit(measurement: &Measurement, peak_rss_bytes: Option<u64>) -> anyhow::Result<()> {
    let mut line = serde_json::to_vec(&WorkerReport { measurement, peak_rss_bytes })?;
    line.push(b'\n');
    let mut stdout = io::stdout().lock();
    stdout.write_all(&line)?;
    stdout.flush()?;
    Ok(())
}

fn worker(args: Worker) -> anyhow::Result<()> {
    let mut report = Measurement::default();
    match measure_module(&args, &mut report) {
        Ok(status) => report.status = Some(status),
        Err(err) => {
            report.status = Some(Status::InfrastructureError);
            report.error = Some(format!("{err:#}"));
        }
    }
    // VmHWM is local to the exec'd worker. wait4's ru_maxrss can also include
    // the supervisor's high-water mark inherited through fork/exec.
    let peak = peak_rss_bytes().map(|rss| rss.max(report.pre_compile_peak_rss_bytes.unwrap_or(0)));
    emit(&report, peak)
}

fn peak_rss_bytes() -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    let kib: u64 = cpu_field(&status, &["VmHWM"])?.strip_suffix(" kB")?.trim().parse().ok()?;
    Some(kib * 1024)
}

fn measure_module(args: &Worker, report: &mut Measurement) -> anyhow::Result<Status> {
    set_limits(args.compiler.memory_limit_mib).context("setting worker resource limits")?;
    let raw = load(args).context("verifying corpus blob")?;
    rayon::ThreadPoolBuilder::new()
        .num_threads(args.compiler.threads as usize)
        .stack_size(STACK_SIZE)
        .build_global()
        .context("creating compiler thread pool")?;
    let config = wasm_config(args.compiler.protocol_version);
    let max_pages = config.limit_config.max_memory_pages;
    // Use the same compiler-only engine as neard's compiler daemon. Never load
    // or instantiate the resulting artifact and do not use any runtime cache.
    type Compile = Box<dyn Fn(&[u8]) -> Result<Vec<u8>, String>>;
    let compile: Compile = match args.compiler.wasmtime {
        Version::V45 => {
            let engine = near_vm_runner::internal::wasmtime_45_compiler_engine(max_pages)
                .map_err(|err| anyhow::anyhow!("creating Wasmtime 45 engine: {err:#}"))?;
            Box::new(move |prepared| {
                engine.precompile_module(prepared).map_err(|err| err.to_string())
            })
        }
        Version::V48 => {
            let engine = near_vm_runner::internal::wasmtime_48_compiler_engine(max_pages)
                .map_err(|err| anyhow::anyhow!("creating Wasmtime 48 engine: {err:#}"))?;
            Box::new(move |prepared| {
                engine.precompile_module(prepared).map_err(|err| err.to_string())
            })
        }
    };
    report.stage = Stage::Prepare;
    emit(report, None)?;
    let (prepared, timing) =
        measure(|| near_vm_runner::prepare::prepare_contract(&raw, &config, VMKind::Wasmtime));
    report.prepare = Some(timing);
    let prepared = match prepared {
        Ok(bytes) => bytes,
        Err(err) => {
            report.error = Some(format!("{err:?}"));
            return Ok(Status::PrepareRejected);
        }
    };
    drop(raw);
    report.prepared_bytes = Some(prepared.len());
    report.stage = Stage::Compile;
    report.pre_compile_peak_rss_bytes = peak_rss_bytes();
    emit(report, None)?;

    // Linux resets the RSS high-water mark to current RSS with clear_refs=5.
    // This gives a compiler-phase peak instead of carrying over a prepare peak.
    let reset = report.pre_compile_peak_rss_bytes.is_some()
        && fs::write("/proc/self/clear_refs", b"5\n").is_ok();
    let (artifact, timing) = measure(|| compile(&prepared));
    report.compile = Some(timing);
    if reset {
        report.compiler_peak_rss_bytes = peak_rss_bytes();
    }
    match artifact {
        Ok(bytes) => {
            report.artifact_bytes = Some(bytes.len());
            Ok(Status::Ok)
        }
        Err(err) => {
            report.error = Some(err.chars().take(2048).collect());
            Ok(Status::CompileRejected)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_validates_order_and_paths() {
        let hash = digest(b"test");
        let row = format!("{hash}\t4\tblobs/test.wasm\tseed-legacy");
        let manifest = format!("{MANIFEST_HEADER}\n{row}\n");
        let entries = parse_manifest(&manifest).unwrap();
        assert_eq!(entries[0].sha256, hash);
        assert_eq!(entries[0].raw_bytes, 4);
        assert!(parse_manifest(&format!("{manifest}{row}\n")).is_err());
        assert!(parse_manifest(&manifest.replace("blobs/", "../")).is_err());
        assert!(parse_manifest(&manifest.replace("blobs/", "/")).is_err());
    }

    #[test]
    fn worker_report_ignores_incomplete_utf8_suffix() {
        let report = WorkerReport {
            measurement: Measurement { stage: Stage::Compile, ..Default::default() },
            peak_rss_bytes: None,
        };
        let mut bytes = serde_json::to_vec(&report).unwrap();
        bytes.extend_from_slice(b"\n{\"error\":\"\xc3");
        let report = read_worker_report(&bytes).unwrap();
        assert!(matches!(report.measurement.stage, Stage::Compile));
    }

    #[test]
    fn rejects_nonempty_output_without_complete_header() {
        let mut output = tempfile::tempfile().unwrap();
        output.write_all(b"unrelated data").unwrap();
        output.rewind().unwrap();
        assert!(resume(&mut output, &Value::Null, &[]).is_err());
        output.rewind().unwrap();
        let mut contents = String::new();
        output.read_to_string(&mut contents).unwrap();
        assert_eq!(contents, "unrelated data");
    }

    #[test]
    fn resumes_after_last_complete_record() {
        let hash = digest(b"test");
        let manifest = format!("{MANIFEST_HEADER}\n{hash}\t4\ttest.wasm\tseed-legacy\n");
        let modules = parse_manifest(&manifest).unwrap();
        let header =
            serde_json::json!({ "type": "run", "manifest_sha256": digest(manifest.as_bytes()) });
        let mut output = tempfile::tempfile().unwrap();
        assert_eq!(resume(&mut output, &header, &modules).unwrap(), 0);
        append(
            &mut output,
            &serde_json::json!({
                "type": "module", "sha256": hash, "raw_bytes": 4,
                "cohort": "seed-legacy", "status": "timeout"
            }),
        )
        .unwrap();
        let end = output.stream_position().unwrap();
        output.write_all(b"{\"incomplete\":").unwrap();
        output.rewind().unwrap();
        assert_eq!(resume(&mut output, &header, &modules).unwrap(), 1);
        assert_eq!(output.metadata().unwrap().len(), end);
        output.rewind().unwrap();
        assert!(resume(&mut output, &Value::Null, &modules).is_err());
    }
}
