import type {ReactNode} from 'react'
import {asNode, DBNode, fmt, stamp, EventLine} from './model'
import {Database, Radio} from "lucide-react"
export function Panel({title,extra,children,cls=''}:{title:string;extra?:ReactNode;children:ReactNode;cls?:string}){
 return <section className={'panel '+cls}><div className="panel-title"><h2>{title}</h2>{extra}</div>{children}</section>
}
export function Table({cols,rows,empty='No observations yet'}:{cols:string[];rows:ReactNode[][];empty?:string}){
 return <div className="table-window"><table><thead><tr>{cols.map((c,i)=><th key={i}>{c}</th>)}</tr></thead><tbody>{rows.map((row,i)=><tr key={i}>{row.map((v,j)=><td key={j}>{v}</td>)}</tr>)}</tbody></table>{!rows.length&&<Empty text={empty}/>}</div>
}
export function Empty({text}:{text:string}){return <div className="empty"><Database size={16}/>{text}</div>}
export function Role({n}:{n:DBNode}){return <span className={'badge '+(n.online?n.role:'offline')}><i/>{n.online?n.role:'offline'}</span>}
export function KVs({rows}:{rows:[string,ReactNode][]}){return <dl>{rows.map(([k,v])=><div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>}
export function Meter({n,total}:{n:number;total:number}){return <div className="meter"><div style={{width:total?Math.min(100,n*100/total)+'%':'0'}}/></div>}
export function Spark({values,large=false,times,cursor=-1,format=v=>fmt(v,2)}:{times?:number[];cursor?:number;values:(number|null)[];large?:boolean;format?:(v:number)=>string}){
 const nums=values.filter((v):v is number=>v!=null)
 if(nums.length<2)return <div className={'await '+(large?'large':'')}>{large?'Collecting measurements…':''}</div>
 const max=Math.max(...nums),min=Math.min(...nums),span=max-min
 const x=(i:number)=>times&&times.at(-1)!>times[0]?(times[i]-times[0])*100/(times.at(-1)!-times[0]):i*100/(values.length-1)
 const path=values.map((v,i)=>v===null?'':((!i||values[i-1]===null||(times&&times[i]-times[i-1]>4000))?'M':'L')+x(i).toFixed(2)+' '+(span>0?38-34*(v-min)/span:22).toFixed(2)).join(' ')
 return <div className={'spark '+(large?'large':'')}><svg viewBox="0 0 100 42" preserveAspectRatio="none" role="img" aria-label={'Observed range '+format(min)+' to '+format(max)}>{cursor>=0&&<rect className="crosshair" x={Math.max(0,Math.min(99.6,x(cursor)-.2))} y="0" width=".4" height="42" fill="var(--fg)"/>}<path d={path} vectorEffect="non-scaling-stroke" fill="none" stroke="currentColor" strokeWidth="1.6"/></svg>{large&&<div className="labels"><span>Min {format(min)}</span><span>Max {format(max)}</span></div>}</div>
}
export function Metric({name,value,sub,points}:{name:string;value:ReactNode;sub:ReactNode;points?:(number|null)[]}){
 return <div className="metric"><label>{name}</label><div className="metric-value">{value}</div><span className="fine">{sub}</span>{points&&<Spark values={points}/>}</div>
}
export function Timeline({items}:{items:(EventLine&{node:number})[]}){
 return <div className="timeline">{!items.length?<Empty text="Waiting for events"/>:items.map((e,i)=><div className="eventline" key={e.node+':'+e.ts_ms+':'+i}><time>{stamp(e.ts_ms)}</time><Radio size={13}/><span className="mono">{asNode(e.node)}</span><strong>{e.kind}</strong><span>{e.detail}</span></div>)}</div>
}
