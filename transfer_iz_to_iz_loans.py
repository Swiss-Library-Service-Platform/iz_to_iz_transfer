###########################
# Transfer IZ to IZ loans #
###########################

# This script transfers loans from IZ source to IZ destination.
# The information about the transfer should be given in an Excel file

# To start the script:
# python transfer_iz_to_iz_loans.py <dataForm.xlsx>

from utils.settings import load_env
import logging
import sys
from almapiwrapper.configlog import config_log
import pandas as pd
from utils import xlstools, processes
from utils.processmonitoring import ProcessMonitor


def main() -> None:
    load_env()

    if len(sys.argv) != 2:
        print("Usage : python transfer_iz_to_iz_loans.py <dataForm.xlsx>")
        sys.exit(1)

    excel_filepath = sys.argv[1]
    log_filename = xlstools.get_raw_filename(excel_filepath)
    config_log(log_filename)

    logging.info(f"Loans transfer from IZ to IZ started: {excel_filepath}")

    xlstools.is_form_valid(excel_filepath)
    xlstools.set_config(excel_filepath)

    config = xlstools.get_config()
    process_monitor = ProcessMonitor(excel_filepath, "Loans")
    nb_treatments = 0
    index_rows = process_monitor.df.loc[~process_monitor.df["Copied"].fillna(False)].index.tolist()

    if len(index_rows) < config["max_treatments"]:
        config["max_treatments"] = len(index_rows)

    if config['max_treatments'] == 0:
        logging.info("No loans to transfer from IZ to IZ")
        return

    for i in index_rows:
        nb_treatments += 1
        if pd.notnull(process_monitor.df.at[i, "Item_id_s"]):
            logging.info(
                f"Processing {nb_treatments} / {config['max_treatments']} - "
                f"row {i}: "
                f"circulation operation on item {process_monitor.df.at[i, 'Item_id_s']}"
            )
        elif pd.notnull(process_monitor.df.at[i, "Barcode_s"]):
            logging.info(
                f"Processing {nb_treatments} / {config['max_treatments']} - "
                f"row {i}: "
                f"circulation operation on item {process_monitor.df.at[i, 'Barcode_s']}"
            )
        elif pd.notnull(process_monitor.df.at[i, "Item_id_d"]):
            logging.info(
                f"Processing {nb_treatments} / {config['max_treatments']} - "
                f"row {i}: "
                f"circulation operation on item {process_monitor.df.at[i, 'Item_id_d']}"
            )
        else:
            logging.info(
                f"Processing {nb_treatments} / {config['max_treatments']} - "
                f"row {i}: "
                "circulation operation without item information"
            )
        processes.loan(i)

        if nb_treatments == config["max_treatments"]:
            logging.info(f"Max number of treatments reached: {config['max_treatments']}")
            break

    logging.info("Loans transfer from IZ to IZ terminated")


if __name__ == "__main__":
    main()
