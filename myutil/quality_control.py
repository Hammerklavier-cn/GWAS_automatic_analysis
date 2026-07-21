import os
import sys
import logging
import subprocess
from dataclasses import replace
from typing import Optional, Literal
from Classes import FileManagement, Gender, GenotypeGroup


def filter_high_missingness(
    fm: FileManagement,
    group: GenotypeGroup,
    save_path_name: str,
    *,
    missingness_threshold: float = 0.02
) -> GenotypeGroup | None:
    """
    Remove SNPs and individuals with high missingness rate.

    Args:
        **fm** (FileManagement): FileManagement object, containing parameters from argparse.
        **group** (GenotypeGroup): Input genotype group; its ``file_prefix`` is filtered.
        **save_path_name** (str): Path name of the output file.
        **missingness_threshold** (float): Threshold of missingness rate.

    Returns:
        GenotypeGroup | None: New group with updated ``file_prefix``, or None on failure.
    """
    input_path_name = group.file_prefix
    logging.basicConfig(level=logging.WARNING,
                        format="%(asctime)s -- %(levelname)s -- %(message)s")
    try:
        logging.info(
            "Removing SNPs and individuals with missingness rate of %s.",
            str(missingness_threshold)
        )
        command: list = [
            fm.plink,
            "--bfile", input_path_name,
            "--geno", str(missingness_threshold),
            "--mind", str(missingness_threshold),
            "--make-bed",
            "--out", save_path_name
        ]
        subprocess.run(command, stdout=subprocess.DEVNULL,
                       stderr=None, check=True)
    except subprocess.CalledProcessError as e:
        logging.error(
            "An error occurred when running plink: %s", e
        )
        return
    except Exception as e:
        logging.error(
            "Unexpected error occurred: %s", e
        )
        return

    logging.info("Missingness filtering completed.")
    return replace(group, file_prefix=save_path_name)


def filter_maf(
    fm: FileManagement,
    group: GenotypeGroup,
    save_path_name: str,
    *,
    maf_threshold: float = 0.01
) -> GenotypeGroup | None:
    """
    Remove SNPs with low minor allele frequency (MAF).

    Args:
        **fm** (FileManagement): FileManagement object, containing parameters from argparse.
        **group** (GenotypeGroup): Input genotype group; its ``file_prefix`` is filtered.
        **save_path_name** (str): Path name of the output file.
        **maf_threshold** (float): Threshold of minor allele frequency.
    Returns:
        GenotypeGroup | None: New group with updated ``file_prefix``, or None on failure.
    """
    input_path_name = group.file_prefix

    logging.info(
        "Removing MAF with threshold of %s.", str(maf_threshold)
    )
    try:
        command = [
            fm.plink,
            "--bfile", input_path_name,
            "--maf", str(maf_threshold),
            "--make-bed",
            "--out", save_path_name
        ]
        subprocess.run(command, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, check=True)
    except subprocess.CalledProcessError as e:
        if not "12" in str(e):
            logging.error(
                "\nWarning: An error occurred when running plink: %s", e
            )
            # raise subprocess.CalledProcessError(e.returncode, e.cmd, e.output, e.stderr)
            return
        return
    except Exception as e:
        logging.error(
            "Unexpected error occurred: %s", e
        )
        return
    logging.info("MAF filtering completed.")
    return replace(group, file_prefix=save_path_name)


def filter_hwe(
    fm: FileManagement,
    group: GenotypeGroup,
    save_path_name: str,
    *,
    hwe_threshold: float = 1e-6
) -> GenotypeGroup | None:
    """
    Filter SNPs based on Hardy-Weinberg equilibrium (HWE) p-values.

    Args:
        fm: FileManagement object containing parameters from argparse.
        group: Input genotype group; its ``file_prefix`` is filtered.
        save_path_name: Path prefix for the output files.
        hwe_threshold: HWE p-value threshold (default: 1e-6, recommended for quantitative traits).

    Returns:
        GenotypeGroup | None: New group with updated ``file_prefix``, or None on failure.
    """
    input_path_name = group.file_prefix
    logging.info(
        "Removing SNPs with HWE p-value threshold of %s.", str(hwe_threshold)
    )
    try:
        command = [
            fm.plink,
            "--bfile", input_path_name,
            "--hwe", str(hwe_threshold), "midp",
            "--make-bed",
            "--out", save_path_name
        ]
        subprocess.run(
            command, stdout=subprocess.DEVNULL, stderr=None, check=True
        )
    except subprocess.CalledProcessError as e:
        logging.error(
            "An error occurred when running plink: %s", e
        )
        return
    except Exception as e:
        logging.error(
            "Unexpected error occurred: %s", e
        )
        return
    logging.info("HWE filtering completed.")
    return replace(group, file_prefix=save_path_name)


def ld_pruning(
    plink_path: str,
    input_path_name: str,
    save_path_name: str,
    window_size: int = 50,
    step_size: int = 5,
    r2_threshold: float = 0.2,
    window_kb_modifier: bool = False
) -> str:
    """
    Calculate linkage disequilibrium (LD).

    Args:
        plink_path (str):
            Path to plink executable.
        input_path_name (str):
            Name of the input file.
        save_path_name (str):
            Path name of the output file.
        gender (Gender):
            Gender (enum) of the samples.
        ethnic (str):
            Ethnicity of the samples.
        window_size (int):
            Window size for LD calculation. Default is 50.
        step_size (int):
            Step size for LD calculation. Default is 5.
        r2_threshold (float):
            Threshold of r^2 values. Default is 0.2.

    Returns:
        output_path_name str | None:
            Path name of the output file. If process failed, returns None.
            Note that the output file has a suffix of ".prune.in" or ".prune.out". You need to
            manually add this in your code.
    """
    try:
        command = [
            plink_path,
            "--bfile", input_path_name,
            "--indep-pairphase", f"{window_size}.kb" if window_kb_modifier else str(window_size), str(step_size), str(r2_threshold),
            "--out", save_path_name,
        ]
        subprocess.run(
            command,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=True)
    except subprocess.CalledProcessError as e:
        logging.error(f"LD pruning failed with error code {e.returncode}")
        raise e
    except Exception as e:
        logging.error("Unexpected error occurred: %s", str(e))
        sys.exit(1)

    logging.info("LD pruning completed successfully")
    return save_path_name
