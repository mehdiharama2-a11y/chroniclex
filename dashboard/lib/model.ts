export type Envelope={eventId:string;eventType:string;correlationId:string;causationId:string|null;producer:string;occurredAt:string;payload:Record<string,unknown>};
export const colorFor=(event:Envelope)=>event.eventType.includes("violation")?"#ef476f":event.producer.includes("ledger")?"#42d392":event.producer.includes("replay")?"#a78bfa":event.eventType.includes("duplicate")?"#f59e0b":"#4ea1ff";
export const graph=(events:Envelope[])=>events.flatMap(event=>[
  {data:{id:event.eventId,label:event.eventType,color:colorFor(event)}},
  ...(event.causationId?[{data:{id:`${event.causationId}-${event.eventId}`,source:event.causationId,target:event.eventId}}]:[])
]);
