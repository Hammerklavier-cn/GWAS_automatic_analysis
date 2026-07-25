# -*- coding: utf-8 -*-

"""
    This is an automatic single and multiple SNP -- phenotype association analysis script.
"""

__authors__ = ["hammerklavier", "akka2318", "Ciztro"]
__version__ = "0.1.2"
__description__ = "Automatic single and multiple SNP -- phenotype association analysis python script."

# import necessary libraries
## standard libraries
import os, logging
import sys
from typing import Optional

import polars as pl

## self-defined libraries
### Self defined logger
from myutil import small_tools
from myutil import complements
from myutil.summarization import RegressionResult, generate_regression_summary
logger = small_tools.create_logger("MainLogger", level=logging.WARN)

from args_setup import myargs
from Classes import FileManagement, Gender, GenotypeGroup, PhenotypeFile, AssociationResult, ALL_ETHNIC_GROUPS
from myutil import association_analysis, group_division, quality_control, small_tools
from myutil.complements import extract_phenotype_info
import myutil.visualisations as vislz

## multiprocessing libraries
import multiprocessing as mp
from multiprocessing import cpu_count
from concurrent.futures import ProcessPoolExecutor, as_completed
from concurrent.futures._base import Future as FutureClass

### Note: the logging library should be gradually replaced with self-defined logger

if __name__ == "__main__":

    print(f"""
    {__description__}
        Authors: {' '.join(__authors__)}
        Version: {__version__}
    """)

    logger.info(f"{os.getcwd()=}")

    mp.set_start_method("spawn")

    # argparse
    ## set up argparse
    parser = myargs.setup()
    args = parser.parse_args()

    ## check args
    myargs.check(parser)

    # file management
    fm = FileManagement(args)

    # progress bar
    progress_bar = small_tools.ProgressBar()

    # standardise source file
    print("Standardising source file...")
    logger.info("Standardising source file...")
    source_file = fm.source_standardisation()
    groups: list[GenotypeGroup] = []

    # complete gender information in .fam and divide population into male and female groups.
    match (fm.gender_info_file_path, fm.divide_pop_by_gender):
        case (str(), True):
            print("Dividing population by gender...")
            logger.info(
                "Completing gender information and dividing population by gender..."
            )
            groups = group_division.divide_pop_by_gender(
                fm.plink,
                input_name=source_file,
                gender_info_path=fm.gender_info_file_path,
            )
        case (str(), False):
            # Complete gender information but do not divide pop by gender
            logger.info("Completing gender information...")
            print("Completing gender information...")
            groups = complements.gender_complement(
                fm.plink,
                input_name=source_file,
                gender_info_path=fm.gender_info_file_path,
            )
        case _:
            print("Gender information is not provided. Skip gender complement.")
            groups = [GenotypeGroup(Gender.UNKNOWN, ALL_ETHNIC_GROUPS, source_file)]

    # divide population into ethnic groups
    match (fm.ethnic_info_file_path, fm.ethnic_reference_path):
        case (str(), str()):
            print("Dividing population into ethnic groups...")
            new_groups: list[GenotypeGroup] = []
            for index, group in enumerate(groups):
                progress_bar.print_progress(
                    f"Divide {os.path.relpath(group.file_prefix)} into ethnic groups...",
                    len(groups),
                    index + 1,
                )
                result = group_division.divide_pop_by_ethnic(
                    fm.plink,
                    group,
                    ethnic_info_path=fm.ethnic_info_file_path,
                    reference_path=fm.ethnic_reference_path,
                    loose_filter=fm.loose_ethnic_filter,
                )
                new_groups.extend(result)
            groups = new_groups
            print("")
            logger.info("Division finished.")
        case (None, str()) | (str(), None):
            logger.warning("Ethnic information provided but not both paths are set, skipping ethnic complement.")
        case _:
            logger.warning("No ethnic information provided, skipping ethnic complement.")
            # groups already carry ethnic = ALL_ETHNIC_GROUPS from the gender stage

    # QC
    ## 1. filter high missingness
    ### visualisation
    print("Visualising missingness...")
    logger.info("Visualising missingness...")
    os.makedirs("missingness_visualisations", exist_ok=True)
    with ProcessPoolExecutor() as pool:
        futures: list[FutureClass] = []
        for index, group in enumerate(groups):
            progress_bar.print_progress(
                f"Visualising missingness for {group.ethnic}...",
                len(groups),
                index + 1
            )
            futures.append(
                pool.submit(
                    vislz.missing,
                    fm,
                    group.file_prefix,
                    os.path.join(os.path.dirname(
                        group.file_prefix), "../", "missingness_visualisations", os.path.basename(group.file_prefix)),
                    gender=group.gender, ethnic=group.ethnic
                )
            )
    print("")
    logging.info("Visualising missingness finished.")

    ### Filtering
    print("Filtering high missingness...")

    with ProcessPoolExecutor() as pool:
        futures: list[FutureClass] = []
        for index, group in enumerate(groups):
            progress_bar.print_progress(
                f"Filtering high missingness for {
                    os.path.relpath(group.file_prefix)}...",
                len(groups),
                index + 1
            )
            futures.append(
                pool.submit(
                    quality_control.filter_high_missingness,
                    fm,
                    group,
                    f"{group.file_prefix}_no_miss",
                    missingness_threshold=0.02
                )
            )
        groups = [
            future.result()
            for future in as_completed(futures)
            if future.result() is not None
        ]
    print()
    logger.info("Filtering high missingness finished.")

    ## 2. filter HWE
    print("Visualising HWE...")
    os.makedirs("./hwe_visualisation", exist_ok=True)
    with ProcessPoolExecutor() as pool:
        for index, group in enumerate(groups):
            progress_bar.print_progress(
                f"Visualising HWE for {os.path.relpath(group.file_prefix)}...",
                len(groups),
                index + 1
            )
            pool.submit(
                vislz.hardy_weinberg,
                fm,
                group.file_prefix,
                os.path.join(os.path.dirname(
                    group.file_prefix), "../", "hwe_visualisation", os.path.basename(group.file_prefix)+"hwe"),
                group.ethnic,
                group.gender
            )
    print("\nFiltering HWE...")
    with ProcessPoolExecutor() as pool:
        futures: list[FutureClass] = []
        for index, group in enumerate(groups):
            progress_bar.print_progress(
                f"Filtering HWE for {os.path.relpath(group.file_prefix)}...",
                len(groups),
                index + 1
            )
            futures.append(
                pool.submit(
                    quality_control.filter_hwe,
                    fm,
                    group,
                    f"{group.file_prefix}_hwe",
                )
            )
        groups = [future.result() for future in as_completed(
            futures) if future.result() is not None]
    logger.info("Filtering HWE finished.")
    print()

    ## 3. filter MAF
    ### visualisation
    print("Visualising MAF...")
    os.makedirs("./maf_visualisation", exist_ok=True)
    with ProcessPoolExecutor() as pool:
        for index, group in enumerate(groups):
            progress_bar.print_progress(
                f"Visualising MAF for {os.path.relpath(group.file_prefix)}...",
                len(groups),
                index + 1
            )
            pool.submit(
                vislz.minor_allele_frequency,
                fm,
                group.file_prefix,
                os.path.join(os.path.dirname(
                    group.file_prefix), "../", "maf_visualisation", os.path.basename(group.file_prefix)+"_maf"),
                gender=group.gender, ethnic=group.ethnic
            )
    logger.info("MAF visualisation finished.")
    print()
    ### filter MAF
    print("Filtering MAF...")
    with ProcessPoolExecutor() as pool:
        futures: list[FutureClass] = []
        for index, group in enumerate(groups):
            progress_bar.print_progress(
                f"Filtering MAF for {os.path.relpath(group.file_prefix)}...",
                len(groups),
                index + 1
            )
            futures.append(
                pool.submit(
                    quality_control.filter_maf,
                    fm,
                    group,
                    f"{group.file_prefix}_maf",
                    maf_threshold=0.01
                )
            )
        groups = [future.result() for future in as_completed(
            futures) if future.result() is not None]
    print()
    logger.info("Filtering MAF finished.")

    ### Calculate LD
    # get (independent) SNPs
    print("Getting SNP number...")
    logger.info("Getting independent SNPs...")
    os.makedirs("ld_pruning", exist_ok=True)

    if fm.ld_correct_bonferroni:
        with ProcessPoolExecutor(max_workers=cpu_count()) as pool:
            futures_dict = {
                group.key: pool.submit(
                    quality_control.ld_pruning,
                    fm.plink,
                    group.file_prefix,
                    f"ld_pruning/indepSNP_{group.key}",
                    window_size=500
                ) for group in groups
            }
            indep_snp_sums = {
                key: small_tools.count_line(f"{prefix.result()}.prune.in")
                for key, prefix in futures_dict.items()
            }
    else:
        snp_sums = {
            group.key: small_tools.count_line(f"{group.file_prefix}.bim")
            for group in groups
        }

    # Future: Additional covariants can be added here (say, age, BMI, ethnic, etc.).
    #         Note that in this programme, sex is forcely included as an covariate.
    #         PCA/MDS is currently disabled (OOM risk); see `myutil/mds.py`.

    # Now we have finished all QC processes.
    # Next, we shall first split the phenotype source files and then perform the GWAS analysis.

    print("Splitting phenotype source files...")
    match fm.phenotype_file_path, fm.phenotype_folder_path:
        case str() as path, None:
            phenotype_files = extract_phenotype_info(
                path, "phenotypes"
            )
        case None, str() as path:
            phenotype_files = [
                PhenotypeFile(os.path.splitext(file)[0], os.path.join(path, file))
                for file in os.listdir(path) if file.endswith(".txt")
            ]
        case _:
            logger.fatal("Theoretically impossible!")
            sys.exit(1)

    # Association analysis

    print("")
    print("Performing GWAS analysis & visualisation...")
    os.makedirs("assoc_pictures", exist_ok=True)
    os.makedirs("assoc_results", exist_ok=True)

    results: list[AssociationResult] = []

    for pheno_index, phenotype in enumerate(phenotype_files):
        for file_index, group in enumerate(groups):
            progress_bar.print_progress(
                f"Calc assoc {f'with perm ' if fm.calc_perm else ''}between {
                    os.path.basename(phenotype.path)
                } and {os.path.basename(group.file_prefix)}",
                len(groups) * len(phenotype_files),
                pheno_index * len(groups) + file_index + 1
            )
            output_name = os.path.join(
                "assoc_results",
                f"{os.path.basename(group.file_prefix)}_{phenotype.name}",
            )
            res = association_analysis.regression_association(
                fm.plink,
                group,
                phenotype,
                output_name,
                covariates=fm.covar_file_path,
                mperm=fm.calc_perm
            )
            if res:
                results.append(res)

    print("")
    print("Visualising association result")
    with ProcessPoolExecutor(max_workers=max(1, int(cpu_count() * 2 / 3))) as pool:
        for index, result in enumerate(results):
            ## Visualise association
            progress_bar.print_progress(
                f"Visualising association of {result.phenotype.name}...",
                len(results),
                index
            )
            n = (indep_snp_sums[result.group.key]
                 if fm.ld_correct_bonferroni
                 else snp_sums[result.group.key])
            if fm.calc_perm:
                pool.submit(
                    vislz.assoc_mperm_visualisation,
                    result.result_file,
                    result.mperm_file,
                    os.path.join("assoc_pictures", os.path.basename(result.output_prefix)),
                    gender=result.group.gender,
                    ethnic_name=result.group.ethnic,
                    phenotype_name=result.phenotype.name,
                    n=n,
                    alpha=fm.alpha,
                )
            else:
                pool.submit(
                    vislz.assoc_visualisation,
                    result.result_file,
                    os.path.join(
                        "assoc_pictures", f"{os.path.basename(result.output_prefix)}_assoc"
                    ),
                    result.group.gender,
                    result.group.ethnic,
                    result.phenotype.name,
                    n=n,
                    alpha=fm.alpha,
                )

    ## 4. Generate summary
    print("")
    print("Generating summary...")
    os.makedirs("summary", exist_ok=True)

    generate_regression_summary(
        [
            RegressionResult(
                result_path=result.result_file,
                mperm_path=result.mperm_file if fm.calc_perm is not None else None,
                gender=result.group.gender,
                ethnic_name=result.group.ethnic,
                phenotype_name=result.phenotype.name,
                bonferroni_n=(indep_snp_sums[result.group.key]
                              if fm.ld_correct_bonferroni
                              else snp_sums[result.group.key]),
                kind=result.kind,
            ) for result in results
        ],
        alpha=fm.alpha,
        output_prefix="summary"
    )
