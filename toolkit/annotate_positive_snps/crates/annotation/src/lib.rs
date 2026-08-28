use anyhow::{Error, Result, anyhow};
use std::{
    ops::Deref,
    path::{Path, PathBuf},
    process::Command,
};

use fm::VcfFile;

pub fn annotate_snps(
    source_vcf: VcfFile,
    dataset: &str,
    output_path: &Path,
) -> Result<VcfFile, Error> {
    let java_path = which::which("java").map_err(|e| anyhow!("Cannot find java: {}", e))?;
    println!("Java path: {}", java_path.display());

    let snpeff_path = std::env::var("SNPEFF_PATH")
        .map_err(|_| anyhow!("SNPEFF_PATH environment variable is not set."))?;

    // Derive the stats file names from the output prefix so that several runs
    // in the same directory do not overwrite each other's statistics.
    let stats_stem = output_path
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    let stats_path = PathBuf::from(format!("{}_stats.csv", stats_stem));
    let html_path = PathBuf::from(format!("{}_summary.html", stats_stem));
    println!("Save stats csv at {}", stats_path.display());

    // java -jar snpEff.jar ann GRCh38.p14 -csvStats stats.csv \
    // /home/jimmy/projects/GWAS_automatic_analysis/toolkit/annotate_positive_snps/run/MRC1_part1_filtered.recode.vcf \
    // > MRC1_part1-filtered-ann.vcf
    let mut command = Command::new(java_path);

    let params = vec![
        "-jar",
        &snpeff_path,
        "ann",
        dataset,
        "-csvStats",
        stats_path.to_str().unwrap(),
        "-htmlStats",
        html_path.to_str().unwrap(),
        source_vcf.deref().to_str().unwrap(),
    ];

    for param in &params {
        command.arg(param);
    }

    command.stdout(std::process::Stdio::piped());

    let mut child = command
        .spawn()
        .map_err(|e| anyhow!("Failed to execute snpeff: {}", e))?;

    let command_output = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("snpeff failed to generate any output."))?;

    let output_vcf = VcfFile::builder(&output_path.with_extension("vcf"))
        .will_be_deleted(true)
        .set_check_existence(false)
        .build()?;
    output_vcf.write_into(&mut std::io::BufReader::new(command_output))?;

    let status = child
        .wait()
        .map_err(|e| anyhow!("Failed to wait for snpeff: {}", e))?;
    if !status.success() {
        return Err(anyhow!(
            "snpEff exited with status {}; the output file may be empty or truncated. \
             Check the dataset name (currently {}) and the SNPEFF_PATH installation.",
            status,
            dataset
        ));
    }

    println!("Finished writing result to {}", (*output_vcf).display());

    Ok(output_vcf)
}
