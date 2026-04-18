import json
from datetime import datetime
import os

def write_manifest(job_name, run_id, input_path, output_path, input_count, output_count, status="SUCCESS"):
    manifest = {
        "job_name": job_name,
        "run_id": run_id,
        "execution_timestamp_utc": datetime.utcnow().isoformat() + "Z",
        "input_path": input_path,
        "output_path": output_path,
        "input_record_count": input_count,
        "output_record_count": output_count,
        "status": status
    }

    manifest_path = os.path.join(output_path, "_MANIFEST.json")
    os.makedirs(os.path.dirname(manifest_path), exist_ok=True)
    
    with open(manifest_path, 'w') as f:
        json.dump(manifest, f, indent=2)
    print(f"Manifest written to {manifest_path}")
