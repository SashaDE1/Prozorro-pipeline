import os
import json
import requests
from datetime import datetime
import time

def fetch_tenders_page(**kwargs):
    ti = kwargs['ti']
    prev_offset = ti.xcom_pull(task_ids='fetch_tenders_step', key='return_value')
    
    base_url = "https://public.api.openprocurement.org/api/2.5/tenders"
    data_dir = "/opt/airflow/data"
    
    if prev_offset:
        request_url = f"{base_url}?offset={prev_offset}"
    else:
        request_url = base_url
    
    response = requests.get(request_url)
    
    if response.status_code == 200:
        data = response.json()
        tenders_feed = data.get('data', [])
        
        if not tenders_feed:
            return prev_offset
            
        full_tenders = []
        for index, item in enumerate(tenders_feed):
            tender_id = item['id']
            detail_url = f"{base_url}/{tender_id}"
            
            try:
                detail_resp = requests.get(detail_url, timeout=10)
                if detail_resp.status_code == 200:
                    tender_data = detail_resp.json().get('data', {})
                    full_tenders.append(tender_data)
            except Exception as e:
                print(f"Ошибка {tender_id}: {e}")
            
            time.sleep(0.05)
            
            if (index + 1) % 20 == 0:
                print(f"{index + 1} из {len(tenders_feed)}")
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"tenders_full_{timestamp}.json"
        filepath = os.path.join(data_dir, filename)
        
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(full_tenders, f, ensure_ascii=False, indent=4)
                    
        next_offset = data.get('next_page', {}).get('offset')
        
        return next_offset
    else:
        raise Exception(f"Ошибка {response.status_code}")