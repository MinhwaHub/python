import time
from datetime import datetime


def timing_decorator(func):
    def wrapper(*args, **kwargs):
        start_time = time.time()
        print(
            f"( Func '{func.__name__}' started at {datetime.fromtimestamp(start_time).strftime('%Y-%m-%d %H:%M:%S')} ) \n"
        )
        result = func(*args, **kwargs)
        end_time = time.time()
        print(
            f"( Func '{func.__name__}' ended at {datetime.fromtimestamp(end_time).strftime('%Y-%m-%d %H:%M:%S')} ) \n"
        )
        elapsed_time = end_time - start_time
        print(f"( Func '{func.__name__}' executed in {elapsed_time:.6f} seconds ) \n")
        return result

    return wrapper
