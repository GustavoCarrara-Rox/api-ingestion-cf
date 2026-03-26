# 1. Standard library imports (Python built-ins)
import os
import logging
import json
import requests

# 2. Third-party imports
import polars as pl

# 3. Local application/library specific imports
from processes.utils import get_secret



GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID")


def get_access_token(client_id: str, client_secret: str, base_url: str) -> str:
  url = f"{base_url}/login/"
  payload = {
      "tipo": "senha",
      "identificador": client_id,
      "segredo": client_secret
  }

  headers = {
        "Content-Type": "application/json"
  }

  try:
    response = requests.post(url, params=payload, headers=headers)
    data = response.json()
  except Exception as e:
    logging.error(f"Não foi possível gerar o token de acesso para a api.")
    return
  return data["token_jwt"]


def get_function_id(token: str, base_url: str) -> str:
    url = f"{base_url}/me/funcoes"
    headers = {"Authorization": f"Bearer {token}"}
    
    try:
        logging.error(f"Accessing the function id.")
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        
        data = response.json()
        
        results = data.get("results", [])
        
        for item in results:
            entidade = item.get("entidade", {})
            if entidade.get("tipo") == "canalvenda":
                function_id  = item.get("id")
                return function_id
        logging.info("No function ids were found.")
        return None
    except Exception as e:
        logging.error(f"Não foi possível gerar o token de acesso para a api.")
        return None
    

def flatten_dict(nested_dict, sep="_"):
    """Transforma JSON aninhado em um dicionário plano"""

    flat_dict = {}
    for key, value in nested_dict.items():
        if isinstance(value, dict):
            for sub_key, sub_value in flatten_dict(value, sep).items():
                flat_dict[f"{key}{sep}{sub_key}"] = sub_value
        else:
            flat_dict[key] = value
    return flat_dict


def extract_data_from_endpoint(
    base_url: str,
    endpoint_url: str,
    headers: dict
) -> pl.DataFrame:
    all_items = []
    url = f"{base_url}{endpoint_url}"
    page = 1
    
    while url:
        try:
            logging.info(f"Fetching data from page {page}")
            
            response = requests.get(url, headers=headers)
            response.raise_for_status()
            data = response.json()
        except Exception as e:
            logging.error(f"Error fetching data from {url}: {e}")
            break
        
        items = data.get("results", [])
        if not items:
            break
        
        all_items.extend(items)
        url = data.get("next")
        page += 1
    
    if not all_items:
        return pl.DataFrame()
    
    flattened_data = [flatten_dict(item) for item in all_items]
    df = pl.DataFrame(flattened_data)
    
    return df
    
    


def extract_data(base_url: str, endpoint: str, load_type: str):
    try:
        client_id = get_secret("matera_api_email")
        client_secret = get_secret("matera_api_secret")

        token = get_access_token(client_id, client_secret, base_url)

        function_id = get_function_id(token, base_url)
        
        if not all([token, function_id]):
            logging.error(f"Missing required MATERA API credentials: token={bool(token)}, function_id={bool(function_id)}")
            return pl.DataFrame()
        
        logging.info("Matera credentials loaded sucessfully")
        
        headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                "User-Funcao": {client_secret}
            }
    except Exception as e:
        logging.error(f"❌ Failed to get API credentials. Terminating script. Error: {e}")
        return pl.DataFrame()
    
    logging.info(f"Processing endpoint: {endpoint}")
    
    try:
        df = extract_data_from_endpoint(base_url, endpoint, headers)
        if not df.is_empty():
            logging.info(f"Processed {endpoint}")
            logging.debug(f"\n{df}")
        else:
            logging.info(f"📄No data found for {endpoint}")
    except Exception as e:
            logging.error(f"❌ Failed to process {endpoint}: {e}", exc_info=True)
            return
    return df
    
    


    
