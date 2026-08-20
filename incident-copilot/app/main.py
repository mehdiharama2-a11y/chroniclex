import hmac,logging,os,time
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from .models import Diagnosis,IncidentBundle
from .provider import DiagnosticProvider,EvidenceProvider,HttpDiagnosticProvider

production=os.getenv("ENVIRONMENT")=="production"
app=FastAPI(title="ChronicleX Incident Copilot",version="1.0.0",docs_url=None if production else "/docs",redoc_url=None if production else "/redoc")
internal_token=os.getenv("COPILOT_INTERNAL_TOKEN")
if production and (not internal_token or len(internal_token.encode())<32): raise RuntimeError("COPILOT_INTERNAL_TOKEN with 32+ bytes is required in production")

@app.middleware("http")
async def security_boundary(request:Request,call_next):
    length=request.headers.get("content-length")
    try: oversized=bool(length and int(length)>262144)
    except ValueError: return JSONResponse({"detail":"invalid content length"},status_code=400)
    if oversized:return JSONResponse({"detail":"request too large"},status_code=413)
    response=await call_next(request)
    response.headers["X-Content-Type-Options"]="nosniff";response.headers["Referrer-Policy"]="no-referrer";response.headers["Content-Security-Policy"]="default-src 'none'; frame-ancestors 'none'"
    return response

def authorize(value:str|None):
    if internal_token and (not value or not hmac.compare_digest(value,internal_token)):raise HTTPException(401,detail="invalid internal credentials")
def configured_provider() -> tuple[DiagnosticProvider,str]:
    url=os.getenv("COPILOT_AI_BASE_URL")
    key=os.getenv("COPILOT_AI_API_KEY")
    model=os.getenv("COPILOT_AI_MODEL")
    if url and key and model:
        return HttpDiagnosticProvider(url,key,model),f"http-ai:{model}"
    return EvidenceProvider(),"evidence-baseline"

provider,provider_name=configured_provider()
audit=logging.getLogger("copilot.audit")

@app.get("/health")
def health(): return {"status":"UP"}

@app.post("/diagnose",response_model=Diagnosis)
async def diagnose(bundle:IncidentBundle,x_internal_token:str|None=Header(default=None)):
    authorize(x_internal_token)
    started=time.perf_counter(); result=await provider.diagnose(bundle)
    valid={event.eventId for event in bundle.events}
    cited={event_id for hypothesis in result.hypotheses for event_id in hypothesis.evidenceEventIds}
    invented=cited-valid
    if invented: raise HTTPException(422,detail=f"provider cited unknown eventIds: {sorted(invented)}")
    audit.info("diagnosis correlation=%s latency_ms=%.2f provider=%s",bundle.correlationId,(time.perf_counter()-started)*1000,provider_name)
    return result
