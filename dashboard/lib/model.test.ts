import {describe,expect,it} from "vitest";import {graph} from "./model";
describe("causal graph",()=>it("links a child to its exact cause",()=>{const elements=graph([{eventId:"b",eventType:"ledger.posted",correlationId:"c",causationId:"a",producer:"ledger-service",occurredAt:"2026-01-01T00:00:00Z",payload:{}}]);expect(elements[1].data).toMatchObject({source:"a",target:"b"})}));
