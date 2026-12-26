from fastapi import FastAPI, Query, HTTPException
from fastapi.responses import StreamingResponse, JSONResponse
import httpx
import os
import re

app = FastAPI(title="Diskwala Downloader API")

@app.get("/")
def root():
    return {"status": "ok", "message": "Diskwala Downloader API running 🚀"}

@app.get("/download")
async def download(url: str = Query(..., description="যে লিংক ডাউনলোড করতে চান")):
    """
    ডাউনলোডার API — একটি URL নিয়ে স্ট্রিম করে ফাইল রিটার্ন করে।
    """
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Invalid URL")

    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=60) as client:
            req = client.stream("GET", url)
            response = await req.__aenter__()

            if response.status_code >= 400:
                raise HTTPException(status_code=response.status_code,
                                    detail="Upstream error")

            # ফাইলের নাম বের করা
            filename = "downloaded_file"
            cd = response.headers.get("content-disposition", "")
            match = re.findall(r'filename="?([^";]+)"?', cd)
            if match:
                filename = match[0]
            else:
                path = url.split("?")[0]
                if "/" in path and "." in path.split("/")[-1]:
                    filename = path.split("/")[-1]

            content_type = response.headers.get("content-type",
                                                 "application/octet-stream")

            async def iter_file():
                try:
                    async for chunk in response.aiter_bytes(chunk_size=1024 * 64):
                        yield chunk
                finally:
                    await req.__aexit__(None, None, None)

            headers = {
                "Content-Disposition": f'attachment; filename="{filename}"'
            }

            return StreamingResponse(
                iter_file(),
                media_type=content_type,
                headers=headers
            )
    except httpx.HTTPError as e:
        raise HTTPException(status_code=502, detail=str(e))

@app.get("/info")
async def file_info(url: str = Query(...)):
    """
    ফাইলের基本信息 (size,type) দেখার জন্য।
    """
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Invalid URL")

    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=30) as client:
            r = await client.head(url)
            return JSONResponse({
                "url": url,
                "status": r.status_code,
                "size": r.headers.get("content-length"),
                "type": r.headers.get("content-type"),
                "filename": os.path.basename(url.split("?")[0])
            })
    except httpx.HTTPError as e:
        raise HTTPException(status_code=502, detail=str(e))
