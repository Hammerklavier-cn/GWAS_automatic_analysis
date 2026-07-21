from io import StringIO
import logging
import os
import re
import subprocess
from typing_extensions import deprecated
from Classes import Gender, GenotypeGroup, PhenotypeFile, AssociationResult
from myutil import small_tools
from typing import Literal
import pandas as pd
import polars as pl


def classify_phenotype_type(
    phenotype_info_path: str,
    has_header=False
) -> Literal["binary", "quantitative"]:
    """
    Classify the phenotype type based on the given phenotype information file.

    The `phenotype information file` should consist of three columns:
        FID
        IID
        Phenotype

    Args:
        phenotype_info_path (str):
            Path to the phenotype information file.
        has_header (bool):
            Whether the phenotype information file has a header.

    Returns:
        Literal["binary", "quantitative"]:
            The phenotype type.
    """

    # Read the phenotype information file
    df = pl.read_csv(
        phenotype_info_path,
        separator="\t",
        has_header=has_header,
        infer_schema=False,
        null_values=["Na", "NaN", "NA", "NAN", "na", "nan", ""]
    )

    if df.width != 3:
        raise ValueError(
            f"Expected 3 columns in phenotype information file, got {df.width}: {df.columns}"
        )

    df.columns = ["FID", "IID", "Phenotype"]

    df = df.cast({"Phenotype": pl.Float32}, strict=False)

    is_binary_sr = df.select(
        pl.when(
            pl.col("Phenotype").is_in([-9., 0., 1., 2.])
        ).then(
            0
        ).otherwise(
            1
        ).alias("is_binary_df")
    ).to_series()

    is_binary_sum = is_binary_sr.sum()

    if is_binary_sum > 0:
        return "quantitative"
    else:
        return "binary"


def binary_association(
    plink_path: str,
    input_name: str,
    phenotype_info_path: str,
    output_prefix: str,
    mperm: int | None = None,
) -> bool:
    """
    Perform a binary association analysis on the given input file.

    The function uses the plink command-line tool to perform the analysis.

    It will generate a association result file named `output_name.assoc`.
    If `mperm` is not None, it will perform a permutation test and generate
    a permutation result file named `output_name.assoc.mperm`.

    Args:
        plink_path (str):
            Path to the plink executable file.
        input_name (str):
            Name of the input file.
        phenotype_info_path (str):
            Path to the phenotype information file.
        output_prefix (str):
            Prefix for the output files.
        mperm (int | None):
            Number of permutations to perform.

    Returns:
        bool:
            True if the analysis was successful, False otherwise.
    """

    logging.info("Performing binary association analysis...")
    command = [
        plink_path,
        "--bfile", input_name,
        "--pheno", phenotype_info_path,
        "--assoc",
    ] + (
        [] if mperm is None
        else [f"mperm={mperm}"]
    ) + [
        "--out", output_prefix
    ]

    try:
        subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError as e:
        logging.error(f"Error running plink: {e}")
        return False

    return True


def quantitative_association(
    plink_path: str,
    group: GenotypeGroup,
    phenotype: PhenotypeFile,
    output_name: str,
    *,
    mperm: int | None = None,
) -> AssociationResult | None:
    """
    Performs a quantitative association analysis on the given input file.

    The function uses the plink command-line tool to perform the analysis.

    It will generate a association result file named `output_name.qassoc`

    Args:
        plink_path (str):
            Path to the plink executable file.
        group (GenotypeGroup):
            Input genotype group; ``group.file_prefix`` is used as the PLINK ``--bfile``.
        phenotype (PhenotypeFile):
            Phenotype file (``path``) and label (``name``).
        output_name (str):
            Name of the output file.
        mperm (int | None):
            Number of permutations, or None to skip permutation testing.

    Returns:
        AssociationResult | None:
            The association result handle, or None if plink failed.
    """
    input_name = group.file_prefix
    phenotype_info_path = phenotype.path
    logging.info("Performing quantitative association analysis...")
    try:
        command = (
            [
                plink_path,
                "--bfile",
                input_name,
                "--pheno",
                phenotype_info_path,
                "--assoc",
                "qt-means",
            ]
            + ([f"mperm={mperm}"] if mperm is not None else [])
            + ["--out", output_name]
        )

        match mperm:
            case int():
                assert len(command) == 10
            case None:
                assert len(command) == 9

        subprocess.run(
            command,
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=None
        )
    except subprocess.CalledProcessError as e:
        logging.warning(f"Error occurred while running plink: {e}")
        return
    except Exception as e:
        print(f"An unexpected error occurred: {e}")
        logging.error(f"Command line: {' '.join(command)}")
        raise e
    logging.info("Quantitative association analysis completed.")
    return AssociationResult(group, phenotype, output_name)

def logistic_regression(
    plink_path: str,
    input_prefix: str,
    phenotype_info_file: str,
    output_prefix: str,
    *,
    covariates: str | None = None,
    mperm: int | None = None,
) -> bool:
    """
    Perform a logistic regression analysis on the given input plink file and phenotype file.
    Plink command-line tool is used to perform the analysis.

Args:
    plink_path (str):
        Path to the plink executable file.
    input_prefix (str):
        Prefix of the input plink binary files.
    phenotype_info_file (str):
        Path to the phenotype information file.
    output_prefix (str):
        Prefix for the output files.
    covariates (str | None, optional):
        Covariates files to include in the analysis. Defaults to None.
    mperm (int | None, optional):
        Number of permutations to perform. Defaults to None.

Returns:
    bool:
        True if the analysis was successful, False otherwise.
    """

    command = [
        plink_path,
        "--bfile", input_prefix,
        # force sex to be included as an covariant; include intercept in the report
        "--logistic", "intercept", "sex", "hide-covar", "genotypic"
    ] + ([f"mperm={mperm}"] if mperm else []) + \
    (["--covar", covariates, "keep-pheno-on-missing-cov"] if covariates else []) + \
    ["--pheno", phenotype_info_file] + \
    ["--out", output_prefix]

    try:
        subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        return False
    return True

def linear_regression(
    plink_path: str,
    input_prefix: str,
    phenotype_info_file: str,
    output_prefix: str,
    *,
    covariates: str | None = None,
    mperm: int | None = None,
) -> bool:
    """
    Perform a linear regression analysis using PLINK.

    This function executes a linear regression analysis on the given input file using the PLINK tool. It generates an output file containing the results of the analysis.

    Args:
        plink_path (str):
            Path to the PLINK executable.
        input_prefix (str):
            Prefix of the input PLINK binary files.
        phenotype_info_file (str):
            Path to the phenotype information file.
        output_prefix (str):
            Prefix for the output files.
        covariates (str | None, optional):
            Path to the covariates file to include in the analysis. Defaults to None.
        mperm (int | None, optional):
            Number of permutations to perform. Defaults to None.

    Returns:
        bool:
            True if the analysis was successful, False otherwise.
    """

    command = [
        plink_path,
        "--bfile", input_prefix,
        "--pheno", phenotype_info_file,
        "--linear", "intercept", "sex", "hide-covar", "genotypic"
    ] + ([f"mperm={mperm}"] if mperm else []) \
    + (["--covar", covariates, "keep-pheno-on-missing-cov"] if covariates else []) + \
    ["--out", output_prefix]

    try:
        subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        return False
    return True

# def assoc_perm(
#     plink_path: str,
#     input_name: str,
#     phenotype_info_path: str,
#     output_name: str,
#     *,
#     mperm: int | None = None,
# ) -> bool:
#     """
#     Perform a binary/quantitative association and permutation tests on the given
#     input plink file and phenotype file. Plink command-line tool is used to
#     perform the analysis.

#     Note:
#         According to plink manual, the calculation is very effective and highly
#         paralleled, yet consumes great amount of computational resource.

#     Args:
#         plink_path (str):
#             Path to plink executable.
#         input_name (str):
#            Name of the input file. Note that the file is of plink binary format yet the
#            name does not contain file extension.
#         phenotype_info_path (str):
#             Path to the phenotype data file.
#         output_name (str):
#             Name of the output file. File extension should be excluded.

#     Returns:
#         res_flag (bool):
#             True if the function is performed successfully, otherwise False.
#     """
#     logging.info("Performing quantitative association analysis with permutation tests.")
#     command = [
#         plink_path,
#         "--bfile", input_name,
#         "--pheno", phenotype_info_path,
#         "--assoc", f"mperm={mperm}" if mperm else "perm",
#         "--out", output_name,
#     ]
#     try:
#         subprocess.run(
#             command,
#             check=True,
#             stdout=subprocess.DEVNULL,
#             stderr=subprocess.DEVNULL,
#         )
#     except subprocess.CalledProcessError as e:
#         logging.warning(f"Error occurred while running plink --assoc: {e}")
#         return False
#     except Exception as e:
#         print(f"An unexpected error occurred while running plink --assoc: {e}")
#         return False
#     return True

def result_filter(
    input_path: str,
    output_path: str,
    gender: Gender,
    ethnic: str,
    phenotype: str,
    *,
    alpha = 0.05,
    adjust_alpha_by_quantity: bool = True
) -> tuple[
    Gender,
    str,
    str,
    Literal["assoc", "qassoc"],
    pl.DataFrame
] | None:
    # Find .assoc or .qassoc file.
    if os.path.exists(f"{input_path}.qassoc"):

        logging.info("Get {input_path}.qassoc, which is a .qassoc file")
        # purge duplicated whitespace
        with open(f"{input_path}.qassoc") as reader:
            content = reader.read().strip()
            content = re.sub(r" {2,}", " ", content)
            content = re.sub(r" +\n +", "\n", content)

        with StringIO() as memory_file:
            memory_file.write(content)
            memory_file.seek(0)

    # Warning! Preprocess input file rrequired!
            qassoc_df = pl.read_csv(
                memory_file,
                separator=" ",
                has_header=True,
                null_values=["NA", "Na", "na", "", "NaN", "nan", "NAN", "Nan"]
            ).with_columns(
                pl.col.P.cast(pl.Float64, strict=False)
            ).drop_nulls()

            if len(qassoc_df) == 0:
                logging.warning("No valid data found in .qassoc file")
                return None

        # qassoc_df.columns = [x.strip() for x in qassoc_df.columns]

        match adjust_alpha_by_quantity:
            case True:
                threshold = alpha / len(qassoc_df)
            case False:
                threshold = alpha

        filtered_df = qassoc_df.filter(
            pl.col.P <= threshold
        ).with_columns(
            gender = pl.lit(gender),
            ethnic = pl.lit(ethnic),
            phenotype = pl.lit(phenotype)
        )

        return gender, ethnic, phenotype, "qassoc", filtered_df

    elif os.path.exists(f"{input_path}.assoc"):

        logging.info("Get {input_path}.assoc, which is a .assoc file")

        with open(f"{input_path}.assoc") as reader:
            content = reader.read().strip()
            content = re.sub(r"[ \t]{2,}", " ", content)
            content = re.sub(r"[ \t]+\n[ \t]+", "\n", content)

        with StringIO() as memory_file:
            memory_file.write(content)
            memory_file.seek(0)

            assoc_df = pl.read_csv(
                memory_file,
                separator=" ",
                has_header=True,
                null_values="NA"
            )

        # qassoc_df.columns = [x.strip() for x in qassoc_df.columns]

        match adjust_alpha_by_quantity:
            case True:
                threshold = alpha / len(assoc_df)
            case False:
                threshold = alpha

        filtered_df = assoc_df.filter(
            pl.col.P < threshold
        ).with_columns(
            gender = pl.lit(gender),
            ethnic = pl.lit(ethnic),
            phenotype = pl.lit(phenotype)
        )

        return gender, ethnic, phenotype, "assoc", filtered_df
    else:
        logging.warning("Neither .assoc nor .qassoc file found for input path: %s", input_path)
        return None

    pass

@deprecated("Ineffective solution powered by pandas. Will be replaced by polars.")
def result_filter_old(
    input_path: str,
    output_path: str,
    gender: Literal["Men", "Women"] | None = None,
    ethnic: str | None = None,
    phenotype: str | None = None,
    *,
    advanced_filter: bool = False,
    err_2_p: float = 0.05
) -> tuple[str|None, str|None, str|None, pd.DataFrame] | None:
    if not os.path.exists(f"{input_path}.qassoc"):
        logging.error("Input file does not exist: %s", f"{input_path}.qassoc")
        """Note: There are two kinds of result files, one with extension .assoc, and one with .qassoc."""
        return

    assoc = pd.read_csv(f"{input_path}.qassoc", sep=r"\s+", index_col=False, skipinitialspace=True)
    threshold = err_2_p / assoc.shape[0]

    assoc_passed = assoc[assoc["P"] < threshold]
    if advanced_filter:
        assoc_passed = assoc_passed[assoc_passed["NMISS"] > 80]
        assoc_passed = assoc_passed[assoc_passed["R2"] > 0.8]

    return gender, ethnic, phenotype, assoc_passed


def multidimensional_scaling(
    plink_path: str,
    input_name: str,
    phenotype_name: str | None,
    phenotype_info_path: str,
    output_path: str,
    dimension_count: int = 10
):
    """
    Perform a multidimensional scaling analysis using PLINK for a quantitive or binary phenotype.

    It will generate a `.assoc.mds` file, which contains the results of the multidimensional scaling analysis.

    Args:
        plink_path (str):
            Path to the plink executable.
        input_name (str):
            Name of the input file. (path excluding the extension)
        phenotype_info_path (str):
            Path to the phenotype information file.
        output_path (str):
            Path to the output file. (path including the extension)
        dimension_count (int):
            Number of dimensions to use for the multidimensional scaling analysis. Defaults to 10.
    Generate File:
        %(output_path)
    """
    logging.info("Perform a multidimensional scaling analysis using PLINK for a quantitive or binary phenotype")
    command = [
        plink_path,
        "--bfile", input_name,
        "--pheno", phenotype_info_path,
        "--cluster",
        "--mds-plot", str(dimension_count),
        "--out", f"{input_name}_{phenotype_name}",
    ]
    subprocess.run(
        command,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=True
    )
    logging.info(
        "Finished calculating multidimensional scaling analysis between %s and %s.",
        phenotype_name,
        input_name
    )
    logging.debug("Transferring file to `--covar`` format")
    mds_result_lf = pl.scan_csv(
        f"{input_name}_{phenotype_name}.mds",
        separator="\t",
        infer_schema=False,
        null_values="NA"
    )

    pass

# def linear_regression(
#     plink_path: str,
#     input_file_name: str,
#     covar_file_path: str,
#     output_file_name: str,
# ):
