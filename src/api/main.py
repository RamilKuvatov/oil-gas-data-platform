from fastapi import FastAPI, File, UploadFile
import uvicorn
import os
import uuid
from datetime import datetime

app = FastAPI()

UPLOAD_DIR = "data/uploads"
os.makedirs(UPLOAD_DIR, exist_ok=True)

@app.get("/")
def root():
    return {"status": "running", "time": datetime.now().isoformat()}

@app.post("/upload")
def upload_file(file: UploadFile = File(...)):
    file_id = str(uuid.uuid4())
    file_path = os.path.join(UPLOAD_DIR, f"{file_id}_{file.filename}")
    
    with open(file_path, "wb") as f:
        f.write(file.file.read())
    
    return {
        "file_id": file_id,
        "filename": file.filename,
        "status": "uploaded"
    }

@app.get("/files")
def list_files():
    files = []
    for f in os.listdir(UPLOAD_DIR):
        files.append({"filename": f})
    return {"files": files}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)