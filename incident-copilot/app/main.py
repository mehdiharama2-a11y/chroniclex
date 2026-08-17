import logging,os,time
from fastapi import FastAPI, HTTPException
from .models import Diagnosis,IncidentBundle
from .provider import DiagnosticProvider,EvidenceProvider,HttpDiagnosticProvider

app=FastAPI(title="ChronicleX Incident Copilot",version="1.0.0")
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
async def diagnose(bundle:IncidentBundle):
    started=time.perf_counter(); result=await provider.diagnose(bundle)
    valid={event.eventId for event in bundle.events}
    cited={event_id for hypothesis in result.hypotheses for event_id in hypothesis.evidenceEventIds}
    invented=cited-valid
    if invented: raise HTTPException(422,detail=f"provider cited unknown eventIds: {sorted(invented)}")
    audit.info("diagnosis correlation=%s latency_ms=%.2f provider=%s",bundle.correlationId,(time.perf_counter()-started)*1000,provider_name)
    return result
