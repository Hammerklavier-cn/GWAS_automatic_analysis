import subprocess
import os, sys, logging
from typing import Literal, Sequence

from Classes import FileManagement, Gender, GenotypeGroup, PhenotypeFile, ALL_ETHNIC_GROUPS
from myutil.small_tools import ProgressBar, create_logger
from deprecated.sphinx import deprecated

import json
import re
# from concurrent.futures import ProcessPoolExecutor, as_completed
# from multiprocessing import Manager
# from concurrent.futures._base import Future as FutureClass

import numpy as np
import pandas as pd
import polars as pl

logger = create_logger("complementLogger", level=logging.WARNING)

# 分割表格，并且只提取了所有表型第一次采样的数据
@deprecated(reason="Deprecated for it doesn't meet project's requirements", version="1.0")
def phenotype_complement(
        input_file,
        output_prefix='table/RD4', # 将会在当前目录下，创建table文件夹，里面创建一系列RD4开头的csv文件
        num_cols_per_file=10
):
    progress_bar = ProgressBar()

    if not input_file.endswith('.csv'):
        return '输入格式错误'

    json_str = {}
    path = os.path.abspath(os.path.dirname(output_prefix))
    if not os.path.exists(path):
        os.makedirs(path)

    header = pd.read_csv(input_file, nrows=0)

    header_list = header.columns.to_list()[1::]
    cols_first_appear = []
    last = ''
    # 用正则不太行，有一些第一批是这样的：f.12000.2.0
    # 记录第一批的col的索引
    for i in range(len(header_list)):
        now = header_list[i].split('.')[1]
        if not last == now:
            last = now
            cols_first_appear.append(i + 1)

    # 分批写入csv
    now_index = 1
    total_count = len(cols_first_appear)
    count = 0
    while now_index < total_count:
        # 写入第一列和依此往后10列，并读取
        cols_to_read = [0]
        end_index = min(now_index + num_cols_per_file - 1, total_count)
        for i in range(now_index, end_index + 1):
            cols_to_read.append(cols_first_appear[i - 1])
        df = pd.read_csv(input_file, usecols=cols_to_read, low_memory=False)

        # 替换NA——>-9
        for i in range(len(df.columns) - 1):
            df.iloc[:, i + 1] = df.iloc[:, i + 1].replace({np.nan: -9, '': -9})

        # 重命名f.eid为IID，新增FID，最前面，等于IID, 输出文件
        output_file = f"{output_prefix}_{count}.txt"
        df.rename(columns={df.columns[0]: 'IID'}, inplace=True)
        df.insert(0, 'FID', df['IID'])
        df.to_csv(output_file, sep=' ', index=False)

        title_list = []
        for title in cols_to_read[1::]:
            title = header.columns.values[title]
            title_list.append(title)
        json_str[output_file] = title_list

        # 更新起始列，以及文件计数
        now_index = end_index + 1
        count += 1

    # 结果写入文件，方便查看
    with open('phenomena.json', 'w') as f:
        f.write(json.dumps(json_str))

    print('再次处理文件，替换-9.0为-9')
    count = 0
    for file in os.listdir(path):
        file_path = os.path.join(path, file)
        with open(file_path, 'r') as f:
            content = f.read()
        with open(file_path + 'temp', 'w') as f:
            f.write(content.replace('-9.0', '-9'))
        os.remove(file_path)
        os.rename(file_path + 'temp', file_path)
        progress_bar(count, total_count // 10 + 1) # type: ignore
        count += 1

## define single work process. Note that in order to make it work properly on Windows system, all variables should be passed by value.
@deprecated("Polars supports native multithreading. This pandas-derived complement function is no longer needed.", version="0.1.0")
def _work_thread(
    header: str, pattern: str,
    generated_files_queue,
    fam_df: pd.DataFrame,
    iid_header: str,
    input_name: str,
    pheno_info_path: str
):
    logger = create_logger("complementLogger", level=logging.DEBUG)
    # save_path = os.path.join(os.path.dirname(input_name), os.path.splitext(os.path.basename(input_name))[0])
    try:
        #-- print(f"\nLaunched process for {header}.")
        #-- print(f"Reading phenotype info from {pheno_info_path}.")
        if pheno_info_path.endswith('.tsv'):
            pheno_df = pd.read_csv(
                pheno_info_path,
                usecols=[iid_header, header], sep=r"\s+",
                dtype=pd.StringDtype()
            )
        elif os.path.splitext(pheno_info_path)[-1] == ".csv":
            pheno_df = pd.read_csv(
                pheno_info_path,
                usecols=[iid_header, header], sep=r",",
                dtype=pd.StringDtype()
            )
        else:
            pheno_df = pd.read_csv(
                pheno_info_path,
                engine="python",
                usecols=[iid_header, header],
                dtype=pd.StringDtype()
            )
        ### 数据清洗 Replace NA and other strings with -9
        #### replace NA with "-9"
        #--- print("Data cleansing...")
        #-- pheno_df.loc[:, iid_header] = pheno_df.loc[:, iid_header].fillna("-9")
        pheno_df.loc[:, header] = pheno_df.loc[:, header].fillna("-9")
        #-- print(pheno_df)
        #### replace all unrecognised strings with "-9"
        #-- print(f"{len(pheno_df)} rows in total")
        ### Examine Failure Rate. If too high, maybe it is not a phenotype column at all.
        failure_count = 0
        for i in range(len(pheno_df)):
            '''if not (i % 100000):
                print(f"{i} rows processed.")'''
            if type(pheno_df.iloc[i, 1]) != str:
                #-- print(f"{pheno_df.iloc[i, 1]} is not a string, replaced with -9")
                pheno_df.iloc[i, 1] = "-9"
            elif not re.match(pattern, str(pheno_df.iloc[i, 1])):
                failure_count += 1
                #-- print(f"{pheno_df.iloc[i, 1]} is not a valid phenotype number, replaced with -9")
                pheno_df.iloc[i, 1] = "-9"
                logger.debug("%s is replaced with -9, for it is does not match pattern %s.", pheno_df.iloc[i, 1], pattern)
            else:
                logger.debug("%s is a valid phenotype number", pheno_df.iloc[i, 1])
            if failure_count / len(pheno_df) > 0.01:
                logger.warning("Failure rate is too high. Maybe %s is not a phenotype column at all.", header)
                return

        ### merge phenotype data with .fam in order to complement FID
        #-- print("merging phenotype data with .fam...")
        pheno_tosave = pd.merge(
            fam_df, pheno_df,
            how="inner", left_on="IID", right_on=iid_header
        ).loc[:, ["FID", "IID", header]]
        #-- print(f"save to file {f'{input_name}_{header}.txt'}")
        pheno_tosave.to_csv(
            f"{input_name}_{header}.txt",
            sep="\t", index=False
        )
        #-- print(f"\ngenerate pheno file {f'{input_name}_{header}.txt'}")
        #-- print("putting ressult into queue...")
        generated_files_queue.put((header, f"{input_name}_{header}.txt"), timeout=1)
        #-- print(f"Done for {header}")

    except Exception as e:
        logger.error("\nError: %s", e)

def extract_phenotype_info(
    pheno_info_path: str,
    save_dir: str,
) -> list[PhenotypeFile]:
    """
    Extract phenotype columns from a tabular file and write each
    as an individual TSV containing [FID, IID, phenotype_value].

    The input file must have at least three columns. The first two
    columns are forcibly renamed to FID and IID regardless of their
    original header names. Each remaining column (index 2 onwards)
    is treated as a phenotype and saved separately.

    Args:
        pheno_info_path (str):
            Path to the phenotype information file (CSV or TSV).
            The separator is inferred from the file extension
            (``\\t`` for ``.tsv``, ``,`` otherwise).
        save_dir (str):
            Directory where per-phenotype TSV files will be written.
            Created automatically if it does not exist.

    Returns:
        list[PhenotypeFile]:
            One ``PhenotypeFile`` per phenotype column, each holding
            the phenotype name and the path to its generated TSV.

    Raises:
        SystemExit: If ``pheno_info_path`` does not exist.
        AssertionError: If the file has fewer than three columns.

    Note:
        Generated files:
            ``{save_dir}/{phenotype}.tsv``
    """

    generated_files: list[PhenotypeFile] = []

    progress_bar = ProgressBar()

    # get header
    '''if not pheno_info_path.endswith('.csv'):
        logger.error("Input file should be a csv file.")
        sys.exit(1)'''
    if not os.path.exists(pheno_info_path):
        logger.error("Phenotype info file does not exist. Given: %s", pheno_info_path)
        sys.exit(1)

    pheno_lf = pl.scan_csv(
        pheno_info_path,
        separator="\t" if pheno_info_path.endswith('.tsv') else ",",
        has_header=True,
        infer_schema=False,
        truncate_ragged_lines=True,
    )
    headers = pheno_lf.collect_schema().names()
    logger.debug("headers: %s", headers)
    assert len(headers) >= 3, "phenotype info file must have at least three columns"

    # Force override first two columns as FID and IID
    if headers[0] != "FID" or headers[1] != "IID":
        headers[0] = "FID"
        headers[1] = "IID"

    os.makedirs(save_dir, exist_ok=True)
    lf_to_save: list[tuple[str, pl.LazyFrame]] = []
    for phenotype in headers[2:]:
        lf = pheno_lf.select([pl.col("FID"), pl.col("IID"), pl.col(phenotype)])
        lf_to_save.append((phenotype, lf))

    phenotype_files: list[PhenotypeFile] = []
    for phenotype, lf in lf_to_save:
        save_path = f"{save_dir}/{phenotype}.tsv"
        lf.sink_csv(save_path, separator="\t")
        phenotype_files.append(PhenotypeFile(name=phenotype, path=save_path))

    return phenotype_files


def gender_complement(
    plink_path: str,
    input_name: str,
    gender_info_path: str,
    gender_reference_path: str
) -> list[GenotypeGroup]:
    """
    complement plink-format file with gender information.

    Args:
        plink (str):
            path to plink executable
        input_path (str):
            input plink-format file name (path without extension)
        gender_info_path (str):
            path to the file which contains gender info of all population
        gender_reference_path (str):
            Path to gender reference file, which offers reference of gender codings to their meanings.
            The file should be in .csv/.tsv/.xlsx/.xls format.
    Returns:
        list[GenotypeGroup]:
            one ``GenotypeGroup`` (``Gender.BOTH_GENDER``, ``ALL_ETHNIC_GROUPS``) pointing at the
            complemented PLINK fileset.
    Raises:
        ValueError:
            if gender_info_path is not a valid path
            if gender_reference_path is not a valid path
            if gender_info_path is not a csv/tsv/xls(x) file
            if gender_reference_path is not a csv/tsv/xls(x) file
    Note:
        This function is written with polars so it doesn't need multiprocessing optimisation.
    """

    logger.info("Reading gender reference file...")
    match os.path.splitext(gender_reference_path)[-1]:
        case ".csv":
            gender_ref_df = pl.read_csv(gender_reference_path, separator=",", infer_schema=False)
        case ".tsv":
            gender_ref_df = pl.read_csv(gender_reference_path, separator="\t", infer_schema=False)
        case ".xlsx":
            gender_ref_df = pl.read_excel(gender_reference_path, infer_schema_length=0)
        case _:
            logger.error("Unsupported file format: %s", os.path.splitext(gender_reference_path))
            sys.exit(3)

    logger.info("Reading gender info file...")
    match os.path.splitext(gender_info_path)[-1]:
        case ".csv":
            gender_info_df = pl.read_csv(gender_info_path, separator=",", infer_schema=False)
        case ".tsv":
            gender_info_df = pl.read_csv(gender_info_path, separator="\t", infer_schema=False)
        case ".xlsx":
            gender_info_df = pl.read_excel(gender_info_path, infer_schema_length=0)
        case _:
            logger.error("Unsupported file format: %s", os.path.splitext(gender_info_path))
            sys.exit(3)

    logger.info("rename columns names...")

    # rename "coding" column in `gender_info_df` to "original_gender_coding"
    pattern = r".*sex.*|.*gender.*"
    for col_name in gender_info_df.columns:
        if re.match(pattern, col_name, re.IGNORECASE):
            gender_info_df = gender_info_df.rename(
                {col_name: "original_gender_coding"}
            )
            break
    else:
        logger.error("No column named 'sex' or 'gender' in %s", gender_info_path)
        sys.exit(1)
    # rename "id" column in gender_info_df to "iid"
    pattern = r".*id.*"
    for col_name in gender_info_df.columns:
        if re.match(pattern, col_name, re.IGNORECASE):
            gender_info_df = gender_info_df.rename(
                {col_name: "iid"}
            )
            break
    else:
        logger.error("No column named 'id' in %s", gender_info_path)
        sys.exit(1)

    # rename "coding" column in `gender_ref_df` to "gender_coding"
    pattern = r"^.*sex.*$|^.*gender.*$|^coding$|^code$"
    for col_name in gender_ref_df.columns:
        if re.match(pattern, col_name, re.IGNORECASE):
            gender_ref_df = gender_ref_df.rename(
                {col_name: "gender_coding"}
            )
            break
    else:
        logger.error(
            "No column named 'sex' or 'gender' in %s. Colnames: %s",
            gender_reference_path,
            ", ".join(gender_ref_df.columns)
        )
        sys.exit(1)
    # rename "original_coding" in `gender_ref_df` to "original_gender_coding"
    pattern = r".*original.*"
    for col_name in gender_ref_df.columns:
        if re.match(pattern, col_name, re.IGNORECASE):
            gender_ref_df = gender_ref_df.rename(
                {col_name: "original_gender_coding"}
            )
            break
    else:
        logger.error("No column contains 'original' in %s", gender_reference_path)
        sys.exit(1)

    # merge gender_serial_reference and gender_info
    # print(gender_info_df)
    # print(gender_ref_df)
    merged_gender_info = gender_info_df.join(
        gender_ref_df,
        left_on="original_gender_coding",
        right_on="original_gender_coding",
        how="inner"
    ).drop(
        "original_gender_coding"
    )

    # merge merged_gender_info and .fam and replace the original one
    ## determine the separator of .fam
    with open(f"{input_name}.fam", 'r') as f:
        first_line = f.readline()
        if first_line.count("\t") > first_line.count(" "):
            separator = "\t"
            logger.info("Detected tab as separator in .fam")
        else:
            separator = " "
            logger.info("Detected space as separator in .fam")

    fam_df = pl.read_csv(f"{input_name}.fam", separator=separator, infer_schema=False)
    fam_df.columns = ["FID", "IID", "PID", "MID", "gender", "pheno"]
    merged_fam = fam_df.join(
        merged_gender_info,
        left_on="IID",
        right_on="iid",
        how="inner"
    ).select("FID", "IID", "gender_coding")
    ## write result to a tsv file
    merged_fam.write_csv(
        f"{input_name}_gender.tsv",
        separator="\t",
        include_header=True,
    )
    logger.info("Successfully complemented gender information")

    # complement gender information by plink `--update-sex`
    output_file_names: list[GenotypeGroup] = []
    plink_cmd = [
        plink_path,
        "--bfile", input_name,
        "--update-sex", f"{input_name}_gender.tsv",
        "--make-bed",
        "--out", f"{input_name}_both-gender"
    ]
    subprocess.run(
        plink_cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.STDOUT,
        check=True,
    )
    logger.info("Successfully complemented gender information by plink")
    output_file_names.append(GenotypeGroup(Gender.BOTH_GENDER, ALL_ETHNIC_GROUPS, f"{input_name}_both-gender"))

    return output_file_names
