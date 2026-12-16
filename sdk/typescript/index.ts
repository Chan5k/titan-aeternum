import {createConnection} from "node:net";
import {randomUUID} from "node:crypto";

export type Json = null | boolean | number | string | Json[] | {[key:string]:Json};
export type SqlResult = { columns?: string[]; rows?: Json[][]; affected?: number; plan?: Json[] };
export class TitanError extends Error {
  constructor(public readonly code:string, msg:string, public readonly leaderId?:number) {
    super(code+": "+msg); this.name="TitanError";
  }
}
type Reply = {ok:boolean,result?:Json,error?:string,code?:string,leader_id?:number};
const delay=(ms:number)=>new Promise<void>(resolve=>setTimeout(resolve,ms));
const ports=[1,2,3,4,5] as const;
type NodeId=typeof ports[number];
const validNode=(n:unknown):n is NodeId=>typeof n==="number"&&ports.some(x=>x===n);
// Encode synchronously before opening a socket. Exceptions thrown in a socket
// callback would otherwise bypass the request Promise and crash the process.
function encode(payload:Record<string,Json>,token:string):string {
  try {
    return JSON.stringify({...payload,token}, (_key,value:unknown) => {
      if (typeof value === "number" && !Number.isFinite(value)) throw new TypeError();
      if (value !== null && !["string","number","boolean","object"].includes(typeof value))
        throw new TypeError();
      return value;
    }) + "\n";
  } catch {
    // Don't include values, potentially including credentials, in error messages.
    throw new TypeError("TITAN requests require acyclic JSON with finite numbers");
  }
}

function validTag(value:unknown):value is string {
  return typeof value === "string" && value.length > 0 &&
    Buffer.byteLength(value) <= 192 && !/\p{Cc}/u.test(value);
}

export class TitanClient {
  private leader:NodeId=1;
  constructor(private readonly token:string, private readonly timeoutMs=7000) {
    if (typeof token !== "string" || !token) throw new Error("Missing TITAN token");
    if (!Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 2_147_483_647)
      throw new TypeError("Invalid TITAN timeout in milliseconds");
  }
  async request(node:NodeId, payload:Record<string,Json>):Promise<Json> {
    if (!validNode(node)) throw new TypeError("Invalid TITAN node");
    const packet=encode(payload,this.token);
    return new Promise<Json>((resolve,reject)=>{
      const sock=createConnection({host:"127.0.0.1",port:9510+node});
      let done=false,bytes=0; const chunks:Buffer[]=[];
      const finish=(error?:Error,value?:Json)=>{
        if(done) return;
        done=true;clearTimeout(timer);sock.destroy();
        if(error) reject(error);else resolve(value??null);
      };
      const timer=setTimeout(()=>finish(new Error("TITAN request timed out; result may be unknown")),this.timeoutMs);
      sock.on("connect",()=>sock.write(packet));
      sock.on("error",finish);
      sock.on("end",()=>finish(new Error("TITAN closed the connection before replying")));
      sock.on("data",(data:Buffer)=>{
        const newline=data.indexOf(10);
        if(newline<0){bytes+=data.length;chunks.push(data);}
        else {bytes+=newline;chunks.push(data.subarray(0,newline));}
        if(bytes>8*1024*1024) return finish(new Error("Oversized TITAN reply"));
        if(newline<0) return;
        try{
          const reply=JSON.parse(Buffer.concat(chunks).toString("utf8")) as Reply;
          if(typeof reply?.ok!=="boolean") throw new Error("Invalid TITAN reply");
          if(!reply.ok) return finish(new TitanError(reply.code??"UNKNOWN",reply.error??"Request failed",reply.leader_id));
          finish(undefined,reply.result);
        }catch(e){finish(e instanceof Error?e:new Error("Bad response"));}
      });
    });
  }
  status(node:NodeId){return this.request(node,{type:"status"});}
  async sql(sql:string,params:Json[]=[],options:{tx?:string,requestId?:string}={}):Promise<SqlResult> {
    if (typeof sql !== "string" || !sql.trim()) throw new TypeError("Expected nonempty SQL");
    if (!Array.isArray(params)) throw new TypeError("Expected an array of SQL parameters");
    // Snapshot scalar values, so mutating the caller's array cannot change a retry.
    const values=[...params];
    for (const value of values) {
      if (value !== null && typeof value !== "string" && typeof value !== "boolean" &&
          !(typeof value === "number" && Number.isFinite(value)))
        throw new TypeError("Expected finite scalar SQL parameters");
    }
    const {tx,requestId=randomUUID()}=options;
    if (!validTag(requestId) || (tx !== undefined && !validTag(tx)))
      throw new TypeError("Invalid TITAN request or transaction ID");
    const payload:Record<string,Json>={type:"sql",sql,params:values,request_id:requestId};
    if(tx !== undefined) payload.tx=tx;
    const retryable=new Set(["NOT_LEADER","TIMEOUT","BUSY","UNAVAILABLE","LEADERSHIP_CHANGED"]);
    const begin=Date.now(); let last:unknown;
    do {
      const nodes=Array.from(new Set([this.leader,...ports]));
      for(const node of nodes) {
        try {
          const value=await this.request(node,payload);
          this.leader=node;return value as SqlResult;
        }catch(e){
          if(e instanceof TypeError) throw e; // Local argument errors are not transient.
          last=e;
          if(e instanceof TitanError){
            if(!retryable.has(e.code)) throw e;
            if(validNode(e.leaderId)) this.leader=e.leaderId;
          }
          if(Date.now()-begin>12000) break;
        }
      }
      await delay(120);
    }while(Date.now()-begin<12000);
    throw new Error("TITAN outcome may be unknown (request "+payload.request_id+")",{cause:last});
  }
  async transaction<T>(work:(query:(sql:string,params?:Json[])=>Promise<SqlResult>)=>Promise<T>):Promise<T> {
    const tx=randomUUID(); const query=(sql:string,params?:Json[])=>this.sql(sql,params,{tx});
    await query("BEGIN");
    let result:T;
    try{result=await work(query);}
    catch(e){await query("ROLLBACK").catch(()=>undefined);throw e;}
    await query("COMMIT"); return result;
  }
}
