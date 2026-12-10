import os
from datetime import date, datetime, timedelta
import pytz
### ENV
ENV = os.environ['ENV']
TODAY_LOG = datetime.now()
today = date.today()
TIME_PATH_LOG= "process_date={}-{:02d}-{:02d}".format(today.year,today.month,today.day)
ROOT_PATH_LOGS='/Volumes/dv_sandbox_user_anastasia_lukina/default/test_log'
