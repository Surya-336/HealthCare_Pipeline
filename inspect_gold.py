import pandas as pd

from configure.config import dim_gold_layer, facts_gold_layer


def inspect_dim_table():

    for dim in dim_gold_layer.glob("*.csv"):
        df = pd.read_csv(dim)

        print(f"reading the dim file : {dim.name}")
        print(f"Total Rows: {len(df)}")
        print(f"Total Columns : {len(df)}\n",
              f"Columns : {list(df.columns)}")

        #print(df.head())


def inspect_fact_table():
    for fact in facts_gold_layer.glob("*.csv"):
        df = pd.read_csv(fact)

        print(f"reading the fact file : {fact.name}")
        print(f"Total Rows: {len(df)}")
        print(f"Total Columns : {len(df)}\n",
              f"Columns : {list(df.columns)}")
        
        #print(df.head())

def main():
    inspect_dim_table()
    inspect_fact_table()

main()