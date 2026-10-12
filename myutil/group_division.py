import re
import subprocess
import polars as pl
import matplotlib.pyplot as plt
from threading import Thread
import logging, os, sys
from multiprocessing import Process
from Classes import FileManagement, Gender, GenotypeGroup, ALL_ETHNIC_GROUPS
from typing import Optional

from myutil.small_tools import create_logger

logger = create_logger("GroupDivisionLogger", level=logging.WARN)

def divide_pop_by_ethnic(
        plink_path: str,
        group: GenotypeGroup,
        *,
        ethnic_info_path: str,
        reference_path: str,
        loose_filter: bool = True
    ) -> list[GenotypeGroup]:
    """
    Divide population by ethnicity.

    The ethnic info file must have exactly three columns -- FID, IID and
    an ethnicity coding, in that order -- whose header names are ignored.
    The coding is translated into an ethnic group name through the
    reference file, which must contain `node_id`, `parent_id` and
    `meaning` columns. No join with the PLINK ``.fam`` file is performed.

    Parameters
    ----------
    group: GenotypeGroup
        Input genotype group; ``group.file_prefix`` is subdivided and ``group.gender`` is
        propagated to every output group.
    ethnic_info_path: str
        Path of the ethnic information file (.csv/.tsv/.xlsx/.xls/.ods),
        with FID, IID and ethnicity coding as its three columns.
    reference_path: str
        Path of the ethnic reference file (TSV), which offers reference of
        ethnic codings to their meanings.
    loose_filter: bool
        If True, each coding is mapped to its parent ethnic group before filtering.
        If False, only fine-grained (leaf) ethnic groups are computed: nodes
        that appear as a parent of other nodes (e.g. "White", "Asian or Asian
        British") are excluded.

    Returns
    -------
    list[GenotypeGroup]
        One ``GenotypeGroup`` per ethnicity, with ``file_prefix`` pointing at the
        ethnicity-specific PLINK fileset.
    """
    input_name = group.file_prefix
    original_gender = group.gender

    # read files
    logger.info("Reading ethnic info file...")
    match os.path.splitext(ethnic_info_path)[-1]:
        case ".csv":
            eth_info = pl.read_csv(ethnic_info_path, separator=",", infer_schema=False)
        case ".tsv":
            eth_info = pl.read_csv(ethnic_info_path, separator="\t", infer_schema=False)
        case ".xlsx" | ".xls":
            eth_info = pl.read_excel(ethnic_info_path, infer_schema_length=0)
        case ".ods":
            eth_info = pl.read_ods(ethnic_info_path, infer_schema_length=0)
        case _:
            logger.error("Unsupported file format: %s", ethnic_info_path)
            sys.exit(3)

    # The ethnic info file is assumed to have exactly three columns:
    # FID, IID and the ethnicity coding; header names are ignored.
    if len(eth_info.columns) != 3:
        logger.error(
            "Ethnic info file must have exactly three columns (FID, IID, ethnicity), got: %s",
            ", ".join(eth_info.columns),
        )
        sys.exit(1)
    eth_info.columns = ["FID", "IID", "ethnic_coding"]

    logger.info("Reading ethnic reference file...")
    eth_ref = pl.read_csv(reference_path, separator="\t", infer_schema=False)

    # Standardise column names of eth_ref
    ## Find "meaning" column in eth_ref
    pattern = r".*meaning.*|.*mean.*"
    for col_name in eth_ref.columns:
        if re.match(pattern, col_name, re.IGNORECASE):
            eth_ref = eth_ref.rename({col_name: "meaning"})
            break
    else:
        logger.error(f"No {pattern} column found in %s", reference_path)
        sys.exit(4)
    # If normal mode, get ethnic coding number and its meaning.
    # if loose mode, get coding number, its parential number
    # (or it self if it is the top node) and its meaning.
    ## Find "node_id" and corresponding ethnic group.
    match loose_filter:
        # If loose filter is True, get parent id
        case True:
            print("Loose ethnic coding")
            eth_ref2 = eth_ref.with_columns(
                pl.when(pl.col.parent_id != "0")
                  .then(pl.col.parent_id)
                  .otherwise(pl.col.node_id)
                  .alias("loose_node_id")
            ).select("node_id", "loose_node_id").join(
                eth_ref.select("node_id", "meaning"),
                how="inner", left_on="loose_node_id", right_on="node_id"
            ).rename({"node_id": "target_coding"})
        case False | None:
            print("No loose ethnic coding")
            # Strict mode: only fine-grained (leaf) groups are computed. A
            # node is a leaf when no other node lists it as its parent, so
            # general groups such as "White" or "Asian or Asian British" are
            # excluded, while childless top nodes like "Chinese" are kept.
            parent_ids = eth_ref.get_column("parent_id").unique().to_list()
            eth_ref2 = eth_ref.filter(
                ~pl.col.node_id.is_in(parent_ids)
            ).select(
                "node_id", "meaning"
            ).rename({"node_id": "target_coding"})

    ## Join ethnic info and reference by the ethnic coding.
    logger.info("Translating ethnic codings into ethnic group names...")
    merged_eth = eth_info.join(
        eth_ref2, how="inner",
        left_on="ethnic_coding",
        right_on="target_coding"
    )

    ## Divide population by ethnicity.
    group_list: list[GenotypeGroup] = []
    ### Divide population into small ethnic groups and save list of individuals in each group.
    ethnic_names = set(eth_ref2.select("meaning").to_series().to_list())

    for ethnic_name in ethnic_names:
        ethnic_subset = merged_eth.filter(
            pl.col.meaning == ethnic_name
        ).select("FID", "IID")
        if ethnic_subset.is_empty():
            logger.warning("No individuals assigned to ethnic group %s; skipped.", ethnic_name)
            continue
        logger.info(f"Dividing population by ethnicity: {ethnic_name}...")
        ## Then write result to a csv file, which should only contain certain columns (FID, IID)
        ethnic_subset.write_csv(
            f"{input_name}_{ethnic_name}.tsv",
            separator="\t",
            include_header=True,
        )
        ## use plink `--keep` parameter to filter individuals.
        plink_cmd = [
            plink_path,
            "--bfile", input_name,
            "--keep", f"{input_name}_{ethnic_name}.tsv",
            "--make-bed",
            "--out", f"{input_name}_{ethnic_name}"
        ]
        subprocess.run(
            plink_cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.STDOUT,
            check=True,
        )

        group_list.append(GenotypeGroup(original_gender, ethnic_name, f"{input_name}_{ethnic_name}"))
        logger.info("Successfully divided population by ethnicity: %s", ethnic_name)

    return group_list


def divide_pop_by_gender(
    plink_path: str,
    *,
    input_name: str,
    gender_info_path: str,
) -> list[GenotypeGroup]:
    """
    Divide population by gender.

    The gender info file is converted to TSV and passed to plink
    `--update-sex` as-is; no column matching or coding translation is
    performed. The file must carry FID and IID as its first two columns
    and plink-compatible sex codes (1 = male, 2 = female, 0 = unknown)
    in the third column. The population is then split into male and
    female groups with `--filter-males` and `--filter-females`.

    Parameters
    ----------
    plink_path: str
        Path of plink executable.
    input_name: str
        The name of input plink files (without extension).
    gender_info_path: str
        Path of the gender info file (.csv/.tsv/.xlsx/.xls/.ods), with
        FID and IID as its first two columns.

    Returns
    -------
    list[GenotypeGroup]
        One group per gender, with ``ethnic`` set to ALL_ETHNIC_GROUPS and
        ``file_prefix`` pointing at the gender-filtered PLINK fileset.
    """

    # generate a .tsv file, containing [FID, IID, Sex] columns.
    # read files
    logger.info("Reading gender info file...")
    match os.path.splitext(gender_info_path)[-1]:
        case ".csv":
            gender_info_df = pl.read_csv(gender_info_path, separator=",", infer_schema=False)
        case ".tsv":
            gender_info_df = pl.read_csv(gender_info_path, separator="\t", infer_schema=False)
        case ".xlsx" | ".xls":
            gender_info_df = pl.read_excel(gender_info_path, infer_schema_length=0)
        case ".ods":
            gender_info_df = pl.read_ods(gender_info_path, infer_schema_length=0)
        case _:
            logger.error("Unsupported file format: %s", gender_info_path)
            sys.exit(3)

    logger.info("Converting gender info file to TSV...")
    gender_info_df.write_csv(
        f"{input_name}_gender.tsv",
        separator="\t",
        include_header=True,
    )

    # divide plink file by gender
    output_file_names: list[GenotypeGroup] = []
    logger.info("Filter males...")
    plink_cmd = [
        plink_path,
        "--bfile", input_name,
        "--update-sex", f"{input_name}_gender.tsv",
        "--filter-males",
        "--make-bed",
        "--out", f"{input_name}_male"
    ]
    subprocess.run(
        plink_cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.STDOUT,
        check=True,
    )
    logger.info("Successfully filtered males.")
    output_file_names.append(GenotypeGroup(Gender.MALE, ALL_ETHNIC_GROUPS, f"{input_name}_male"))
    logger.info("Filter females...")
    plink_cmd = [
        plink_path,
        "--bfile", input_name,
        "--update-sex", f"{input_name}_gender.tsv",
        "--filter-females",
        "--make-bed",
        "--out", f"{input_name}_female"
    ]
    subprocess.run(
        plink_cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.STDOUT,
        check=True,
    )
    logger.info("Successfully filtered females.")
    output_file_names.append(GenotypeGroup(Gender.FEMALE, ALL_ETHNIC_GROUPS, f"{input_name}_female"))
    return output_file_names # place holder for mypy check
