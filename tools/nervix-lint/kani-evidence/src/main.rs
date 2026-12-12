use std::{env, fs, process};

use nervix_kani_evidence::{Evidence, Expected, check};

fn main() {
    let args: Vec<_> = env::args().skip(1).collect();
    if args.len() != 10 {
        eprintln!(
            "expected: evidence.json commit cbmc rustc target harness source solver witnesses \
             typed.json"
        );
        process::exit(2);
    }
    let result = (|| {
        let record: Evidence = serde_json::from_slice(&fs::read(&args[0])?)?;
        let witnesses: usize = args[8].parse()?;
        check(
            &record,
            &Expected {
                commit: &args[1],
                cbmc: &args[2],
                rustc: &args[3],
                target: &args[4],
                harness_name: &args[5],
                source: &args[6],
                solver: &args[7],
                witnesses,
            },
        )
        .map_err(std::io::Error::other)?;
        fs::write(&args[9], serde_json::to_vec_pretty(&record)?)?;
        Ok::<_, Box<dyn std::error::Error>>(())
    })();
    if let Err(error) = result {
        eprintln!("invalid Kani evidence: {error}");
        process::exit(1);
    }
}
