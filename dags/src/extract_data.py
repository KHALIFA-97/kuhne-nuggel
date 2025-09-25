import requests
from typing import Dict,List
from .logger import Logger

class RequestClientAPI:
    def __init__(
        self,
        base_url:str,
        api_key:str|None,
        auth_url:str|None,
        timeout:int=30,
        with_auth:bool=False
        ):
        """"
        Class Constructor
        """
        self.base_url=base_url
        self.api_key=api_key
        self.auth_url=auth_url
        self.timeout=timeout
        self.with_auth=with_auth
          
    def get_req(self,api_endpoint:str,limit:int|None)-> List[Dict]|None:
        
        get_api= self.base_url + api_endpoint
        
        if self.with_auth:
            api_key=self.api_key
            headers={
                "Authorization": f"{api_key}",
                "Content-type":"application/json"
            }
        else:
            headers={
                "Content-type":"application/json"
            }
        if limit:
            params={
                "limit":limit
            }
        else:
            params={}
        try:
            response=requests.get(url=get_api,headers=headers,params=params,timeout=self.timeout)
            response.raise_for_status()
            if response.json() is not None:
                if isinstance(response.json(),dict):
                    data=[response.json()]
                else:
                    data=response.json()
            return data
        
        except requests.exceptions.ConnectionError as c:
            Logger.error(f"Connection Error occurred: {c}")
        except requests.exceptions.Timeout as t:
            Logger.error(f"Timeout issue occurred: {t}")
        except requests.exceptions.RequestException as e:
            Logger.error(f"Exception Error occurred: {e}")    
    
    def post_req(self,api_endpoint:str,body=List(dict)|None)->int|None:
        
        post_api= self.base_url + api_endpoint
        
        if self.with_auth:
            api_key=self.api_key
            headers={
                "Authorization": f"{api_key}",
                "Content-type":"application/json"
            }
        else:
            headers={
                "Content-type":"application/json"
            }
        if body:
            body_=body
        else:
            body_={}
        try:
            response=requests.post(url=post_api,headers=headers,json=body_,timeout=self.timeout)
            response.raise_for_status()
            return response.status_code
        
        except requests.ConnectionError as c:
            Logger.error(f"Connection Error occurred: {c}")
        except requests.Timeout as t:
            Logger.error(f"Timeout issue occurred: {t}")
        except requests.exceptions as e:
            Logger.error(f"Exception Error occurred: {e}")          
    