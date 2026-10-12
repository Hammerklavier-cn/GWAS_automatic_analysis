from polars.exceptions import DuplicateError
from dataclasses import dataclass
import logging, os
import sys
import polars as pl

from Classes import Gender
from myutil.association_analysis import parse_regression_result


@dataclass
class QassocResult:
    """Results from `plink --assoc`

    Attributes:
        qassoc_path (str): Path to the `qassoc` file.
        qt_means_path (str | None): Path to the `qt_means` file.
        mperm_path (str | None): Path to the `mperm` file.
        gender (Gender): Gender.
        ethnic_name (str): Ethnicity.
        phenotype_name (str): Name of the phenotype.
        bonferroni_n (int):
            Number of tests for computing ``P' = P * bonferroni_n`` (Bonferroni-adjusted
            raw p-value).  This column is always written to the summary TSV, but
            **its role depends on whether mperm data is present**:

              - ``mperm_path is None``: ``P'`` is the primary corrected p-value used
                for significance filtering (``P' < alpha``).
              - ``mperm_path is not None``: ``PERM_P_2`` (from the ``.mperm`` file,
                already max(T) familywise-corrected by PLINK) replaces ``P'`` as the
                significance filter.  ``P'`` is kept as an informational/comparison
                column only.

    Note that file extensions are expected for all three files.
    """

    qassoc_path: str
    qt_means_path: str | None
    mperm_path: str | None
    gender: Gender
    ethnic_name: str
    phenotype_name: str
    bonferroni_n: int


def generate_quantitative_summary(
    qassoc_results: list[QassocResult],
    alpha: float,
    output_prefix: str,
) -> None:
    """Generate a summary of the quantitative association analysis, including
    `summary-q.tsv` and `summary-qt_means.tsv` (if `qt_means_path` is not None).

    Significance filtering uses ``PERM_P_2`` when the mperm file is present
    (max(T) familywise-corrected empirical p-value from PLINK permutation), and
    falls back to ``P'`` (Bonferroni-corrected raw p-value, ``P * bonferroni_n``)
    when mperm is absent.

    Args:
        qassoc_results (list[QassocResult]): List of QassocResult objects.
        alpha (float): Significance threshold.
        output_prefix (str): Prefix for the output files.
    """
    concat_qassoc_results_list: list[pl.DataFrame] = []
    sig_concat_qassoc_results_list: list[pl.DataFrame] = []
    concat_qassoc_header: list[str] = []

    qt_mean_results_list: list[pl.DataFrame] = []
    sig_qt_mean_results_list: list[pl.DataFrame] = []

    for qassoc_res in qassoc_results:
        concat_qassoc_res, qt_mean_res = _concat_qassoc_mperm_mean(qassoc_res)

        # Append `concat_qassoc_results`
        match concat_qassoc_header:
            case []:
                concat_qassoc_header = concat_qassoc_res.columns
            case list() as header:
                assert header == concat_qassoc_res.columns

        concat_qassoc_results_list.append(concat_qassoc_res)

        # Append `qt_mean_results`
        if qt_mean_res is not None:
            qt_mean_results_list.append(qt_mean_res)

        # Find out significant SNP
        sig_concat_qassoc_res = concat_qassoc_res.filter(
            pl.col("PERM_P_2" if "PERM_P_2" in concat_qassoc_header else "P'") < alpha
        )

        if sig_concat_qassoc_res.height > 0:
            # Append `sig_concat_qassoc_results`
            sig_concat_qassoc_results_list.append(sig_concat_qassoc_res)

            if qt_mean_res is not None:
                # Append `sig_qt_mean_results`
                sig_qt_mean_res = qt_mean_res.join(
                    sig_concat_qassoc_res.select(["CHR", "SNP"]),
                    on=["CHR", "SNP"],
                    how="inner",
                )
                if sig_qt_mean_res.height > 0:
                    sig_qt_mean_results_list.append(sig_qt_mean_res)

    # concat results and write to files
    logging.info("saving qassoc summary to %s-q.tsv", output_prefix)
    concat_qassoc_results_df = pl.concat(
        concat_qassoc_results_list, how="vertical", rechunk=True
    )
    concat_qassoc_results_df.write_csv(
        f"{output_prefix}-q.tsv", separator="\t", include_header=True
    )

    logging.info(
        "saving significant qassoc summary to %s-q-significant.tsv", output_prefix
    )
    if len(sig_concat_qassoc_results_list) > 0:
        sig_concat_qassoc_results_df = pl.concat(
            sig_concat_qassoc_results_list, how="vertical", rechunk=True
        )
        sig_concat_qassoc_results_df.write_csv(
            f"{output_prefix}-q-significant.tsv", separator="\t", include_header=True
        )
    else:
        logging.info(
            "No significant results found, skipping %s-q-significant.tsv", output_prefix
        )

    logging.info("saving qt-means summary to %s-qt_means.tsv", output_prefix)
    if len(qt_mean_results_list) > 0:
        concat_qt_mean_results_df = pl.concat(
            qt_mean_results_list, how="vertical", rechunk=True
        )
        concat_qt_mean_results_df.write_csv(
            f"{output_prefix}-qt_means.tsv", separator="\t", include_header=True
        )
    else:
        logging.info(
            "No qt_means results found, skipping %s-qt_means.tsv", output_prefix
        )

    logging.info(
        "saving significant qt-means summary to %s-qt_means-significant.tsv",
        output_prefix,
    )
    if len(sig_qt_mean_results_list) > 0:
        sig_qt_mean_results_df = pl.concat(
            sig_qt_mean_results_list, how="vertical", rechunk=True
        )
        sig_qt_mean_results_df.write_csv(
            f"{output_prefix}-qt_means-significant.tsv",
            separator="\t",
            include_header=True,
        )
    else:
        logging.info(
            "No significant qt_means results found, skipping %s-qt_means-significant.tsv",
            output_prefix,
        )


def _concat_qassoc_mperm_mean(
    qassoc_result: QassocResult,
) -> tuple[pl.DataFrame, pl.DataFrame | None]:
    """Join *.qassoc*, *.qassoc.mperm* (if exists), *.qassoc.mean* (if exists) files

    Args:
        qassoc_result (QassocResult): QassocResult object.
    """
    logging.debug(
        "Generating qassoc summary for %s %s, %s",
        qassoc_result.gender.value,
        qassoc_result.ethnic_name,
        qassoc_result.phenotype_name,
    )

    if not os.path.exists(qassoc_result.qassoc_path):
        logging.error("File '%s' not found.", qassoc_result.qassoc_path)
        raise FileNotFoundError(f"File '{qassoc_result.qassoc_path}' not found.")
    if qassoc_result.mperm_path is not None and not os.path.exists(
        qassoc_result.mperm_path
    ):
        logging.error("File '%s' not found.", qassoc_result.mperm_path)
        raise FileNotFoundError(f"File '{qassoc_result.mperm_path}' not found.")
    if qassoc_result.qt_means_path is not None and not os.path.exists(
        qassoc_result.qt_means_path
    ):
        logging.error("File '%s' not found.", qassoc_result.qt_means_path)
        raise FileNotFoundError(f"File '{qassoc_result.qt_means_path}' not found.")

    qassoc_df = _parse_qassoc_file(qassoc_result.qassoc_path)
    try:
        # Compute Bonferroni-adjusted raw p-value: P' = P * bonferroni_n
        # This is the primary adjusted p-value *only* when mperm data is absent.
        # When mperm data IS present, the .mperm file's EMP2 column
        # (renamed to PERM_P_2 below) provides the max(T) familywise-corrected
        # empirical p-value from PLINK's permutation procedure, and PERM_P_2
        # takes precedence for significance filtering.  P' is still written to
        # the output TSV as an informational / comparison column.
        qassoc_df = qassoc_df.with_columns(
            pl.col("P").mul(qassoc_result.bonferroni_n).alias("P'")
        )
    except Exception as e:
        print(qassoc_df)
        raise e

    if qassoc_result.mperm_path is not None:
        mperm_df = _parse_mperm_file(qassoc_result.mperm_path).rename(
            {"EMP1": "PERM_P_1", "EMP2": "PERM_P_2"}
        )

        # Left join: every tested SNP stays in the summary even when the mperm
        # report is missing variants; their PERM_P_* are null and never pass
        # the significance filter.  An inner join would silently drop them.
        qassoc_df = qassoc_df.join(
            mperm_df,
            on=["CHR", "SNP"],
            how="left",
        )

    qassoc_df = qassoc_df.with_columns(
        pl.lit(qassoc_result.gender.value).alias("gender"),
        pl.lit(qassoc_result.ethnic_name).alias("ethnic"),
        pl.lit(qassoc_result.phenotype_name).alias("phenotype"),
    )

    if qassoc_result.qt_means_path is not None:
        qt_means_df = _parse_qt_means_file(qassoc_result.qt_means_path)

        qt_means_mean_df = qt_means_df.filter(pl.col("VALUE") == "MEAN")

        assert qt_means_mean_df.height > 0

        # Left join for the same reason as the mperm join above: SNPs absent
        # from the qt-means report keep their row with null G11/G12/G22.
        qassoc_df = qassoc_df.join(
            qt_means_mean_df.select(
                pl.col("CHR"),
                pl.col("SNP"),
                pl.col("G11"),
                pl.col("G12"),
                pl.col("G22"),
            ),
            on=["CHR", "SNP"],
            how="left",
        )

    else:
        qt_means_df = None

    match qassoc_result.mperm_path, qassoc_result.qt_means_path:
        case str(), str():
            expected_columns = [
                "CHR",
                "SNP",
                "BP",
                "NMISS",
                "BETA",
                "SE",
                "R2",
                "T",
                "P",
                "P'",
                "PERM_P_1",
                "PERM_P_2",
                "gender",
                "ethnic",
                "phenotype",
                "G11",
                "G12",
                "G22",
            ]
            try:
                assert qassoc_df.columns == expected_columns
            except AssertionError:
                logging.error(
                    "Skipping %s due to mismatched columns: Expected %s, got %s",
                    qassoc_result.mperm_path,
                    expected_columns,
                    qassoc_df.columns,
                )
                sys.exit(1)
        case None, str():
            assert qassoc_df.columns == [
                "CHR",
                "SNP",
                "BP",
                "NMISS",
                "BETA",
                "SE",
                "R2",
                "T",
                "P",
                "P'",
                "gender",
                "ethnic",
                "phenotype",
                "G11",
                "G12",
                "G22",
            ]
        case str(), None:
            assert qassoc_df.columns == [
                "CHR",
                "SNP",
                "BP",
                "NMISS",
                "BETA",
                "SE",
                "R2",
                "T",
                "P",
                "P'",
                "PERM_P_1",
                "PERM_P_2",
                "gender",
                "ethnic",
                "phenotype",
            ]
        case None, None:
            assert qassoc_df.columns == [
                "CHR",
                "SNP",
                "BP",
                "NMISS",
                "BETA",
                "SE",
                "R2",
                "T",
                "P",
                "P'",
                "gender",
                "ethnic",
                "phenotype",
            ]
        case _:
            raise Exception("Theoretically unreachable!")

    return qassoc_df, qt_means_df


def _parse_qassoc_file(qassoc_path: str) -> pl.DataFrame:
    """
    Parse a `.qassoc` file into a pl.DataFrame

    Args:
        qassoc_path (str): Path to the .qassoc file.

    Returns:
        pl.DataFrame: Parsed DataFrame with columns:
            - CHR: Chromosome
            - SNP: SNP identifier
            - BP: Base pair position
            - NMISS: Number of non-missing samples
            - BETA: Regression coefficient
            - SE: Standard error
            - R2: R-squared value
            - T: T-statistic
            - P: P-value
    """

    logging.debug("Parsing .qassoc file: %s", qassoc_path)

    if not os.path.exists(qassoc_path):
        logging.error("File '%s' not found.", qassoc_path)
        raise FileNotFoundError(f"File '{qassoc_path}' not found.")

    qassoc_df = pl.read_csv(
        qassoc_path,
        has_header=False,
        skip_rows=1,
        new_columns=["whole_line"],
    )
    qassoc_df = qassoc_df.select(
        pl.col("whole_line")
        .str.strip_chars()
        .str.replace_all(r"\s+", " ")
        .str.split(" ")
    )

    assert (
        len(qassoc_df.select(pl.col("whole_line").first()).to_series().to_list()[0])
        == 9
    )

    headers = ["CHR", "SNP", "BP", "NMISS", "BETA", "SE", "R2", "T", "P"]
    qassoc_df = qassoc_df.select(
        [
            pl.col("whole_line").list.get(i).alias(header)
            for i, header in enumerate(headers)
        ]
    ).with_columns(
        pl.col("BP").cast(pl.Int64),
        pl.col("NMISS").cast(pl.UInt32),
        pl.col("BETA").cast(pl.Float64, strict=False),
        pl.col("SE").cast(pl.Float64, strict=False),
        pl.col("R2").cast(pl.Float64, strict=False),
        pl.col("T").cast(pl.Float64, strict=False),
        pl.col("P").cast(pl.Float64, strict=False),
    ).drop_nulls()

    return qassoc_df


def _parse_mperm_file(mperm_path) -> pl.DataFrame:
    """
    Parse a `.qassoc.mperm` file into a pl.DataFrame

    Args:
        mperm_path (str): Path to the .qassoc.mperm file.

    Returns:
        pl.DataFrame: Parsed DataFrame with columns:
            - CHR: Chromosome
            - SNP: SNP identifier
            - EMP1: Empirical p-value (pointwise), or lower-p-value permutation count
            - EMP2: Corrected empirical p-value (max(T) familywise) or permutation count
    """
    logging.debug("Parsing .mperm file: %s", mperm_path)

    if not os.path.exists(mperm_path):
        logging.error("File '%s' not found.", mperm_path)
        raise FileNotFoundError(f"File '{mperm_path}' not found.")

    mperm_df = pl.read_csv(
        mperm_path,
        has_header=False,
        skip_rows=1,
        new_columns=["whole_line"],
    )
    mperm_df = mperm_df.select(
        pl.col("whole_line")
        .str.strip_chars()
        .str.replace_all(r"\s+", " ")
        .str.split(" ")
    )

    assert (
        len(mperm_df.select(pl.col("whole_line").first()).to_series().to_list()[0]) == 4
    )

    headers = ["CHR", "SNP", "EMP1", "EMP2"]
    mperm_df = mperm_df.select(
        [
            pl.col("whole_line").list.get(i).alias(header)
            for i, header in enumerate(headers)
        ]
    ).with_columns(pl.col("EMP1").cast(pl.Float64), pl.col("EMP2").cast(pl.Float64))

    return mperm_df


def _parse_qt_means_file(qt_means_path: str) -> pl.DataFrame:
    """Parses a .qassoc.means file into a DataFrame.

    Args:
        qt_means_path (str): Path to the .qassoc.means file.

    Returns:
        pl.DataFrame: Parsed DataFrame with columns:
            - CHR
            - SNP
            - VALUE
            - G11
            - G12
            - G22
    """
    if not os.path.exists(qt_means_path):
        raise FileNotFoundError(f"File '{qt_means_path}' not found.")

    qt_means_df = pl.read_csv(
        qt_means_path,
        has_header=False,
        skip_rows=1,
        new_columns=["whole_line"],
    )
    qt_means_df = qt_means_df.select(
        pl.col("whole_line")
        .str.strip_chars()
        .str.replace_all(r"\s+", " ")
        .str.split(" ")
    )

    assert (
        len(qt_means_df.select(pl.col("whole_line").first()).to_series().to_list()[0])
        == 6
    )

    headers = ["CHR", "SNP", "VALUE", "G11", "G12", "G22"]
    return qt_means_df.select(
        [
            pl.col("whole_line").list.get(i).alias(header)
            for i, header in enumerate(headers)
        ]
    )


# --------------------------------------------------------------------------- #
# Regression (--linear / --logistic) summary
# --------------------------------------------------------------------------- #

from typing import Literal


@dataclass
class RegressionResult:
    """Results from ``plink --linear`` / ``plink --logistic``.

    Attributes:
        result_path (str): Path to the ``.assoc.linear`` / ``.assoc.logistic`` file.
        mperm_path (str | None): Path to the ``.assoc.<kind>.mperm`` file, or None.
        gender (Gender): Gender.
        ethnic_name (str): Ethnicity.
        phenotype_name (str): Name of the phenotype.
        bonferroni_n (int):
            Number of tests for ``P' = P * bonferroni_n``.  Used as the primary
            corrected p-value when mperm is absent; kept as an informational
            column otherwise (``PERM_P_2`` takes precedence then).
        kind (Literal["linear", "logistic"]): Which regression produced the report.
            Determines whether ``EFFECT`` is a beta (linear) or an odds ratio
            (logistic).
    """

    result_path: str
    mperm_path: str | None
    gender: Gender
    ethnic_name: str
    phenotype_name: str
    bonferroni_n: int
    kind: Literal["linear", "logistic"]


def _parse_regression_mperm_file(mperm_path: str) -> pl.DataFrame:
    """Parse a ``.assoc.linear.mperm`` / ``.assoc.logistic.mperm`` file.

    The file has a header line; the standard ``--assoc`` mperm layout is
    ``CHR SNP EMP1 EMP2`` while the regression mperm report may additionally
    carry a ``STAT`` column, so the columns are read by name from the header.

    Returns a DataFrame with ``SNP, EMP1, EMP2``.
    """
    logging.debug("Parsing regression .mperm file: %s", mperm_path)
    if not os.path.exists(mperm_path):
        raise FileNotFoundError(f"{mperm_path} not found.")

    with open(mperm_path) as reader:
        header = reader.readline().split()

    mperm_df = pl.read_csv(
        mperm_path,
        has_header=False,
        skip_rows=1,
        new_columns=["whole_line"],
    )
    mperm_df = mperm_df.select(
        pl.col("whole_line")
        .str.strip_chars()
        .str.replace_all(r"\s+", " ")
        .str.split(" ")
    )
    mperm_df = mperm_df.select(
        [pl.col("whole_line").list.get(i).alias(name) for i, name in enumerate(header)]
    )

    keep = [c for c in ("SNP", "EMP1", "EMP2") if c in mperm_df.columns]
    mperm_df = mperm_df.select(keep).with_columns(
        pl.col("EMP1").cast(pl.Float64, strict=False),
        pl.col("EMP2").cast(pl.Float64, strict=False),
    ).drop_nulls(subset=["EMP2"])
    return mperm_df


def generate_regression_summary(
    regression_results: list[RegressionResult],
    alpha: float,
    output_prefix: str,
) -> None:
    """Generate a summary of ``--linear`` / ``--logistic`` association results.

    Writes ``<output_prefix>-assoc.tsv`` (all variants) and
    ``<output_prefix>-assoc-significant.tsv`` (variants passing the significance
    threshold).  Significance is decided per result: ``PERM_P_2`` (max(T)
    familywise-corrected empirical p-value from PLINK permutation) when that
    result's mperm file was loaded, otherwise ``P'`` (Bonferroni-corrected raw
    p-value ``P * bonferroni_n``).

    The 7th column of a regression report is the regression coefficient
    (``--linear``) or the odds ratio (``--logistic``); it is normalised to a
    single ``EFFECT`` column and the original model is recorded in ``kind`` so a
    single run that mixes binary and quantitative phenotypes can be summarised
    together.

    Covariate-effect rows (retained because ``hide-covar`` is no longer used) are
    included in the summary for reference, but the Bonferroni correction only
    applies to the additive SNP tests: ``P' = P * bonferroni_n`` is computed for
    ``TEST == "ADD"`` rows and left blank for covariate rows.  Likewise,
    permutation p-values (``PERM_P_1``/``PERM_P_2``) are only attached to the
    additive rows, so covariate rows never participate in significance calling.

    Args:
        regression_results (list[RegressionResult]): List of RegressionResult objects.
        alpha (float): Significance threshold.
        output_prefix (str): Prefix for the output files.
    """
    concat_list: list[pl.DataFrame] = []
    sig_keys_list: list[pl.DataFrame] = []

    for res in regression_results:
        try:
            regression_df = parse_regression_result(res.result_path)
        except FileNotFoundError as e:
            logging.warning(f"{e}. Skipping.")
            continue
        if regression_df.height == 0:
            logging.warning("No data in %s, skipping.", res.result_path)
            continue

        # Bonferroni-corrected raw p-value P' = P * bonferroni_n is only
        # meaningful for the additive SNP test; covariate tests are not
        # multiple-testing-corrected (their P' is left blank).
        regression_df = regression_df.with_columns(
            pl.when(pl.col("TEST") == "ADD")
            .then(pl.col("P") * res.bonferroni_n)
            .otherwise(None)
            .alias("P'")
        )

        mperm_loaded = False
        if res.mperm_path is not None:
            try:
                mperm_df = _parse_regression_mperm_file(res.mperm_path).rename(
                    {"EMP1": "PERM_P_1", "EMP2": "PERM_P_2"}
                )
                mperm_loaded = True
            except FileNotFoundError:
                # Must match the parsed mperm schema (SNP/PERM_P_1/PERM_P_2, no
                # CHR): a CHR here would join in as CHR_right and break the
                # vertical concat below.
                schema = {"SNP": pl.String, "PERM_P_1": pl.Float64, "PERM_P_2": pl.Float64}
                mperm_df = pl.DataFrame(schema=schema)
            # Attach the permutation p-values via a left join so the original
            # per-variant row order (each SNP's ADD/covariate rows together) is
            # preserved; the values are then blanked out on non-additive rows
            # since permutation only describes the per-variant test.
            try:
                regression_df = regression_df.join(mperm_df, on="SNP", how="left").with_columns(
                    pl.when(pl.col("TEST") == "ADD")
                        .then(pl.col("PERM_P_1"))
                        .otherwise(None)
                        .alias("PERM_P_1"),
                    pl.when(pl.col("TEST") == "ADD")
                        .then(pl.col("PERM_P_2"))
                        .otherwise(None)
                        .alias("PERM_P_2"),
                )
            except DuplicateError as e:
                logging.warning(f"{e}\n\nleft:{regression_df.columns}\n{regression_df}\n\nright:{mperm_df.columns}\n{mperm_df}")
        else:
            regression_df = regression_df.with_columns(
                pl.lit(None, dtype=pl.Float64).alias("PERM_P_1"),
                pl.lit(None, dtype=pl.Float64).alias("PERM_P_2"),
            )

        regression_df = regression_df.with_columns(
            pl.lit(res.gender.value).alias("gender"),
            pl.lit(res.ethnic_name).alias("ethnic"),
            pl.lit(res.phenotype_name).alias("phenotype"),
            pl.lit(res.kind).alias("kind"),
        )

        # Significance is called on this result's own corrected p-value:
        # PERM_P_2 when its mperm data loaded, else the Bonferroni P'.
        sig_keys_list.append(
            regression_df.filter(
                (pl.col("TEST") == "ADD")
                & (pl.col("PERM_P_2" if mperm_loaded else "P'") < alpha)
            )
            .select("SNP", "phenotype", "gender", "ethnic")
            .unique()
        )

        concat_list.append(regression_df)

    if len(concat_list) == 0:
        logging.warning("No regression results to summarise.")
        return

    # concat preserves the per-result order; record it as a global index so the
    # significant-report join (which reorders) can be sorted back into the
    # original per-variant grouping afterwards.
    concat_df = pl.concat(
        concat_list,
        how="vertical",
        rechunk=True,
    ).with_row_index("_order")
    logging.info(
        "saving regression summary to %s-assoc.tsv", output_prefix
    )
    concat_df.drop("_order").write_csv(
        f"{output_prefix}-assoc.tsv", separator="\t", include_header=True
    )

    # Significance is decided on the additive rows only (covariate rows have a
    # null P'/PERM_P_2 and so never pass the filter on their own), each result
    # on its own corrected p-value (PERM_P_2 with mperm data, P' otherwise).
    # However, the covariate-effect rows (SEX, AGE, ...) for those significant
    # SNPs should be retained in the significant report: the per-result
    # (SNP, phenotype, gender, ethnic) keys collected above are joined back to
    # the full table, pulling in every TEST row belonging to the same
    # (variant, group, phenotype) regression.
    sig_keys = pl.concat(sig_keys_list, how="vertical", rechunk=True).unique()
    if sig_keys.height > 0:
        sig_df = concat_df.join(
            sig_keys, on=["SNP", "phenotype", "gender", "ethnic"], how="inner"
        ).sort("_order")
        logging.info(
            "saving significant regression summary to %s-assoc-significant.tsv",
            output_prefix,
        )
        sig_df.drop("_order").write_csv(
            f"{output_prefix}-assoc-significant.tsv", separator="\t", include_header=True
        )
    else:
        logging.info(
            "No significant regression results found, skipping %s-assoc-significant.tsv",
            output_prefix,
        )
