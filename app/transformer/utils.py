from pyspark.sql import functions as f, Window
from datetime import datetime

def get_latest_records(self, key, order_by_col):
    """Retrieve the latest records from a Dataframe for every unique combination of specified
    columns ("key" argument). Latest records are determined from the "order_by_col" column.

    Most useful for finding the latest record for DIM tables.

    :param key: a list of column names that represent a unique key identifier (aside from
    order_by_col) for each record
    :param order_by_col: the name of the column which indicates the order in which each record
    was created. Must be sortable with the highest records being the latest.
    :return: A Dataframe
    """

    w = Window().partitionBy(key).orderBy(f.col(order_by_col).desc())
    output_df = self.withColumn("rank", f.rank().over(w)) \
        .where(f.col("rank") == 1).drop("rank")
    return output_df


def get_spark_config_item_value(item, sc):
    list_of_spark_config_items = sc._conf.getAll()
    spark_config_dict = dict(list_of_spark_config_items)

    return spark_config_dict[item]


def get_curr_timestamp():
    return str(datetime.now().strftime("%Y-%m-%d %H:%M:%S"))

def check_hive_table_existance(hc, db_name, table_name):
    df = hc.sql("""show tables in {db} like '{tb}' """.format(db = db_name, tb=table_name))
    return df.count() > 0


def add_process_dt_col(df):
    """
    Add a timestamp column with the processing date of the record
    :param df:
    :return:
    """
    df = df.withColumn('BV_PROCESS_INGEST_DATE',
                       f.to_timestamp(f.lit(utils.get_curr_timestamp()),
                                      "yyyy-MM-dd HH:mm:ss"))
    return df
