import pandas as pd
from .logger import Logger
from typing import List


class CleanData:
    def __init__(
        self,
        data: List[dict],
        required_columns:List
        ):
        self.data=data
        self.required_columns=required_columns
        
    
    def clean_data(self)->pd.DataFrame:
        df=pd.DataFrame(self.data)
        
        
        missing_columns={col for col in self.required_columns not in df.columns}
        if missing_columns:
            Logger(f"Data set not valid, some required columns are not present: {missing_columns}")
            raise ValueError(f"Data set not valid, some required columns are not present: {missing_columns}")
        
        try:
            df.dropna(subset=['transaction_id','resource_id'],inplace=True)
            df.drop_duplicates(subset=['transaction_id'])

            df['operation_date']= pd.to_datetime(df['date'],errors='coerce').fillna('')
            df['amount']=pd.to_numeric(df['amount'],errors='coerce').fillna(0)

            if df['email'].dtype == object:
                at_not_contains=~df['email'].str.contains('@',na=False)
                df.loc[at_not_contains,'email']=''
            return df
        except Exception as e:
            Logger(f"Error occurred during data cleaning: {e}")
            return df
            