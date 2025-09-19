import pandas as pd
from typing import Dict

def check_min_users(df: pd.DataFrame, min_users: int = 10) -> Dict[str,int]:
    res = {'rows': len(df), 'distinct_users': int(df['user_id'].nunique() if 'user_id' in df.columns else 0)}
    if res['rows'] == 0:
        raise AssertionError('No rows')
    if res['distinct_users'] < min_users:
        raise AssertionError(f"distinct users {res['distinct_users']} < {min_users}")
    return res
