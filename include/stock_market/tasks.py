from airflow.hooks.base import BaseHook
from minio import Minio
from io import BytesIO
import json
from airflow.exceptions import AirflowNotFoundException

BUCKET_NAME = 'stock-market'

def _get_minio_client():
    """
    Function to create a MinIO client using connection details from Airflow.
    """
    minio = BaseHook.get_connection('minio')
    
    client = Minio(
        endpoint=minio.extra_dejson['endpoint_url'].split('//')[1],
        access_key=minio.login,
        secret_key=minio.password,
        secure=False
    )
    
    return client


def _get_stock_prices(url: str, symbol: str):
    """
    Function to fetch stock prices from the API.
    """
    import requests
    import json
    
    url = f"{url}{symbol}?metrics=high?&interval=1d&range=1y"
    api = BaseHook.get_connection('stock_market_api')
    print(f"Fetching stock prices for {symbol} from {url}")

    response = requests.get(url, headers=api.extra_dejson['headers'])
    print(f"Response status code: {response.status_code}")

    if response.status_code == 200:
        return json.dumps(response.json()['chart']['result'][0])
    else:
        raise Exception(f"Failed to fetch stock prices: {response.status_code}")
    

def _store_prices(stock):
    """Function to store stock prices in MinIO.
    """
    
    print(f"Storing stock prices in MinIO bucket")

    client = _get_minio_client() 

    if not client.bucket_exists(BUCKET_NAME):
        client.make_bucket(BUCKET_NAME)
    stock = json.loads(stock)
    symbol = stock['meta']['symbol']
    data = json.dumps(stock, ensure_ascii=False).encode('utf8')
    objw = client.put_object(
        bucket_name=BUCKET_NAME,
        object_name=f'{symbol}/prices.json',
        data=BytesIO(data),
        length=len(data)
    )
    return f'{objw.bucket_name}/{symbol}'

def _get_formatted_csv(path):
    """
    Function to retrieve the formatted CSV file from MinIO.
    """
    client = _get_minio_client()
    print("Retrieving formatted CSV file from MinIO")
    
    prefix_name = f"{path.split('/')[1]}/formatted_prices/"
    objects = client.list_objects(BUCKET_NAME, prefix=prefix_name, recursive=True)
    
    for obj in objects:
        if obj.object_name.endswith('.csv'):
            print(f"Found formatted CSV file: {obj.object_name}")
            return obj.object_name
        
    return AirflowNotFoundException(f"No formatted CSV file found in bucket {BUCKET_NAME} with prefix {prefix_name}")