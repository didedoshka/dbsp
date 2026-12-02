use crate::{Batch, Engine, Error, feldera::FelderaEngine, incremental::IncrementalEngine, naive::NaiveEngine, sorted_rows, trace};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::num::NonZeroUsize;
use std::process::{Command, Stdio};
use std::time::Instant;

const HEADER: &str = "run,engine,batch,operation,row_changes,elapsed_ns,rss_after_bytes";

#[derive(Serialize, Deserialize)]
struct Timing<'a> {
    batch: usize,
    operation: &'a str,
    changes: usize,
    ns: u128,
    rss: u64,
}

fn loaded<E: Engine>(mut engine: E, initial: Batch) -> Result<E, Error> {
    engine.update(&initial.changes)?;
    if sorted_rows(engine.view())? != initial.expected {
        return Err("initial view mismatch".into());
    }
    Ok(engine)
}

pub fn replay(name: &str, path: &str, every: NonZeroUsize, sample_rss: bool) -> Result<(), Error> {
    let mut batches = trace(path)?;
    let initial = batches.next().ok_or("missing initial tables")??;
    let run = |engine: &mut dyn Engine| measure(engine, batches, every, sample_rss);
    match name {
        "incremental" => run(&mut loaded(IncrementalEngine::default(), initial)?),
        "naive" => run(&mut loaded(NaiveEngine::default(), initial)?),
        "feldera" => {
            let mut engine = loaded(FelderaEngine::new("sql/01.sql")?, initial)?;
            engine.ingress_requests = 0;
            engine.completion_polls = 0;
            run(&mut engine)?;
            if !sample_rss {
                eprintln!("Feldera ingress_requests={} completion_polls={}", engine.ingress_requests, engine.completion_polls);
            }
            Ok(())
        }
        _ => Err(format!("unknown engine {name}").into()),
    }
}

fn measure(engine: &mut dyn Engine, mut batches: impl Iterator<Item = Result<Batch, Error>>, every: NonZeroUsize, sample_rss: bool) -> Result<(), Error> {
    let mut output = BufWriter::new(std::io::stdout().lock());
    let mut record = |batch, operation: &str, changes, ns, rss| -> Result<(), Error> {
        if sample_rss {
            serde_json::to_writer(&mut output, &(batch, operation, rss))?;
        } else {
            serde_json::to_writer(&mut output, &Timing { batch, operation, changes, ns, rss })?;
        }
        writeln!(output)?;
        Ok(())
    };
    let mut batch = 0;
    loop {
        let window = batches.by_ref().take(every.get()).collect::<Result<Vec<_>, _>>()?;
        let Some(last) = window.last() else { break };
        let mut updates = Vec::with_capacity(window.len());
        let interval = Instant::now();
        for input in &window {
            let start = Instant::now();
            engine.update(&input.changes)?;
            let ns = start.elapsed().as_nanos();
            let rss = if sample_rss { engine.rss()? } else { 0 };
            updates.push((input.changes.len(), ns, rss));
        }
        let read = Instant::now();
        let view = std::hint::black_box(engine.view());
        let end = Instant::now();
        let rss = if sample_rss { engine.rss()? } else { 0 };
        let rows = sorted_rows(view)?;
        if rows != last.expected {
            return Err(format!("batch {}: expected {:?}, observed {rows:?}", batch + window.len(), last.expected).into());
        }
        let mut changes_in_window = 0;
        for (changes, ns, rss) in updates {
            batch += 1;
            changes_in_window += changes;
            record(batch, "update", changes, ns, rss)?;
        }
        record(batch, "view", 0, (end - read).as_nanos(), rss)?;
        record(batch, "interval", changes_in_window, (end - interval).as_nanos(), rss)?;
    }
    record(batch, "end", 0, 0, engine.rss()?)?;
    Ok(output.flush()?)
}

pub fn bench(name: &str, path: &str, every: NonZeroUsize, repeats: NonZeroUsize) -> Result<(), Error> {
    let exe = std::env::current_exe()?;
    let pass = |mode: &str| -> Result<Vec<u8>, Error> {
        let output = Command::new(&exe).args([mode, name, path, &every.to_string()]).stderr(Stdio::inherit()).output()?;
        if !output.status.success() {
            return Err(format!("{name} {mode} exited with {}", output.status).into());
        }
        Ok(output.stdout)
    };
    println!("{HEADER}");
    for run in 1..=repeats.get() {
        let timing = pass("_time")?;
        let sampling = pass("_rss")?;
        let mut samples = serde_json::Deserializer::from_slice(&sampling).into_iter::<(usize, &str, u64)>();
        for record in serde_json::Deserializer::from_slice(&timing).into_iter::<Timing>() {
            let t = record?;
            let (batch, op, rss) = samples.next().ok_or("missing RSS sample")??;
            if (t.batch, t.operation) != (batch, op) {
                return Err("RSS replay operation differs".into());
            }
            let rss = if op == "end" { t.rss } else { rss };
            println!("{run},{name},{batch},{op},{},{},{rss}", t.changes, t.ns);
        }
        if samples.next().is_some() {
            return Err("extra RSS sample".into());
        }
    }
    Ok(())
}

pub fn summary(path: &str) -> Result<(), Error> {
    #[derive(Default)]
    struct Totals { changes: u64, ns: u128, rss: Option<u64> }
    let mut runs = BTreeMap::new();
    let mut lines = BufReader::new(File::open(path)?).lines();
    if lines.next().transpose()?.as_deref() != Some(HEADER) {
        return Err("expected a dbsp benchmark CSV".into());
    }
    for line in lines {
        let line = line?;
        let fields: Vec<_> = line.split(',').collect();
        let [run, engine, _, op, changes, ns, rss] = fields.as_slice() else { return Err(format!("invalid CSV row: {line}").into()) };
        let total: &mut Totals = runs.entry((engine.to_string(), run.parse::<usize>()?)).or_default();
        match *op {
            "interval" => { total.changes += changes.parse::<u64>()?; total.ns += ns.parse::<u128>()?; }
            "end" => total.rss = Some(rss.parse()?),
            "update" | "view" => {}
            _ => return Err(format!("unknown operation {op}").into()),
        }
    }
    if runs.is_empty() { return Err("no benchmark runs".into()); }
    let mut metrics = BTreeMap::new();
    for ((engine, run), total) in runs {
        let ns = total.ns as f64;
        if total.ns == 0 { return Err(format!("{engine} run {run} has no measured interval").into()); }
        let [time, throughput, memory]: &mut [Vec<f64>; 3] = metrics.entry(engine).or_default();
        time.push(ns / 1e3);
        throughput.push(1e9 * total.changes as f64 / ns);
        memory.push(total.rss.ok_or("missing end RSS")? as f64 / 1048576.0);
    }
    println!("| Engine | Metric | Median | Min | Max |\n| --- | --- | ---: | ---: | ---: |");
    for (engine, [time, throughput, memory]) in metrics {
        for (metric, mut values, digits) in [("update → view, µs/series", time, 3), ("row changes/s", throughput, 0), ("end RSS, MiB", memory, 3)] {
            values.sort_by(f64::total_cmp);
            let n = values.len();
            let median = (values[(n - 1) / 2] + values[n / 2]) / 2.0;
            println!("| {engine} | {metric} | {median:.digits$} | {:.digits$} | {:.digits$} |", values[0], values[n - 1]);
        }
    }
    Ok(())
}
