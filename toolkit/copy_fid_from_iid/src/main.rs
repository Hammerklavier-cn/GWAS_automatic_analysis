use std::{path::PathBuf, sync::Arc};

use clap::Parser;
use copy_fid_from_iid::standardize;
use polars::prelude::*;

mod errors;
mod parser;

#[derive(Parser, Debug)]
#[command(author, version, about)]
#[command(help_template = "\
{before-help}{name} Version {version}
Written by: {author}
{about}

{usage-heading} {usage}

{all-args}{after-help}
")]
struct Args {
    #[arg(short, long)]
    input_file: PathBuf,

    #[arg(short, long, help = "Path to the output file. Separator is tab.")]
    output_path: PathBuf,

    #[arg(
        long = "IID-index",
        default_value_t = 0,
        help = "Index of IID column in the input file. Counting starts from 0."
    )]
    iid_index: usize,

    #[arg(long, default_value_t = false)]
    has_header: bool,

    #[arg(
        long,
        default_value_t = '\t',
        help = "Separator character used in the input file. Default to tab."
    )]
    separator: char,

    #[arg(short = 'v', long, help = "Enable verbose mode")]
    verbose: bool,
}

fn main() {
    if let Err(e) = run() {
        eprintln!("Error: {e}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    // Only apply a default log level when the user hasn't configured `RUST_LOG`
    // themselves, so an existing `RUST_LOG` value is respected.
    if std::env::var_os("RUST_LOG").is_none() {
        let level = if args.verbose { "debug" } else { "info" };
        // SAFETY: this runs at the very start of `main`, before any other threads exist.
        unsafe { std::env::set_var("RUST_LOG", level) };
    }

    // The logger must be initialized before any `log` call, otherwise early
    // messages are silently dropped.
    env_logger::init();

    if args.verbose {
        log::info!("Verbose mode enabled.");
    } else {
        log::debug!("Verbose mode disabled.");
    }

    log::info!("Input file: {}", args.input_file.display());
    log::info!("Export to: {}", args.output_path.display());
    log::info!("Separator: {}", args.separator);

    parser::validate_input_file(&args.input_file)?;

    let mut lf = LazyCsvReader::new(PlRefPath::from(args.input_file.to_str().unwrap()))
        .with_separator(args.separator as u8)
        .with_has_header(args.has_header)
        .finish()?;

    // The column count comes from the CSV schema, which is inferred from the
    // first few rows only — the whole file is never read here.
    let columns = lf.collect_schema()?.len();

    log::info!("Got {} columns", columns);

    if args.iid_index >= columns {
        return Err(errors::Error::ColumnsIndexOutOfBounds {
            index: args.iid_index,
            max: columns.saturating_sub(1),
        }
        .into());
    }

    log::info!("Generating result...");

    let res_lf = standardize(lf, args.iid_index as i64)?;

    log::info!("Writing result to {}", args.output_path.display());

    // Stream the result straight to disk so files larger than RAM can be
    // processed; this mirrors Python's `LazyFrame.sink_csv`.
    let csv_options = CsvWriterOptions {
        include_header: args.has_header,
        serialize_options: Arc::new(SerializeOptions {
            separator: b'\t',
            ..Default::default()
        }),
        ..Default::default()
    };

    let _ = res_lf
        .sink(
            SinkDestination::File {
                target: SinkTarget::Path(PlRefPath::from(args.output_path.to_str().unwrap())),
            },
            FileWriteFormat::Csv(csv_options),
            UnifiedSinkArgs::default(),
        )?
        .collect_with_engine(Engine::Streaming)?;

    log::info!("Done!");

    Ok(())
}
