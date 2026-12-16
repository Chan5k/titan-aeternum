import {memo, useMemo, useState} from 'react'
import {ChevronLeft, ChevronRight, Copy, Download, ArrowUpDown, Search} from 'lucide-react'
import {fmt, QueryResult} from './model'
import {Empty} from './ui'
function value(v:unknown){return v===null?'NULL':typeof v==='string'?v:JSON.stringify(v)}
function csv(v:unknown) {
 const text=value(v)
 const guarded=typeof v==='string'&&/^[\s\u0000-\u001f]*[=+@-]/.test(text)?"'"+text:text
 return '"'+guarded.replaceAll('"','""')+'"'
}
function render(v:unknown) {
 if(v===null)return <em className="fine">NULL</em>
 const text=value(v)
 if(typeof v==='object'||text.length>128)return <details><summary>{text.slice(0,68)}…</summary><pre>{text}</pre></details>
 return text
}
export const ResultGrid=memo(function ResultGrid({result}:{result:QueryResult}){
 const [query,filter]=useState(''),[page,move]=useState(0),[sort,order]=useState<{col:number;dir:1|-1}>()
 const [selection,select]=useState(new Set<number>()),[msg,notify]=useState('')
 const rows=useMemo(()=>{
   const term=query.trim().toLowerCase()
   const out=result.rows.map((row,id)=>({row,id})).filter(({row})=>!term||row.some(v=>value(v).toLowerCase().includes(term)))
   if(sort)out.sort((a,b)=>{
     const x=a.row[sort.col],y=b.row[sort.col]
     return sort.dir*(x===y?0:x===null?-1:y===null?1:typeof x==='number'&&typeof y==='number'?x-y:value(x).localeCompare(value(y)))
   })
   return out
 },[result,sort,query])
 const last=Math.max(0,Math.ceil(rows.length/100)-1), visible=rows.slice(page*100,page*100+100)
 function extract(){return (selection.size?rows.filter(v=>selection.has(v.id)):rows).map(v=>v.row)}
 function exportRows(format:'csv'|'json'){
  const output=extract()
  const data=format==='csv'?[result.columns,...output].map(row=>row.map(csv).join(',')).join('\r\n'):JSON.stringify({columns:result.columns,rows:output})
  const link=document.createElement('a')
  link.download='titan-result.'+format
  link.href=URL.createObjectURL(new Blob([data],{type:format==='csv'?'text/csv;charset=utf-8':'application/json'}))
  link.click()
  setTimeout(()=>URL.revokeObjectURL(link.href),1000)
 }
 async function copy(){
   try{
    const out=extract()
    await navigator.clipboard.writeText([result.columns,...out].map(row=>row.map(csv).join('\t')).join('\n'))
    notify('Copied '+fmt(out.length)+' rows')
   }catch{notify('Clipboard unavailable. Use CSV.')}
 }
 return <>
  <div className="toolbar gridtools"><Search size={14}/><input aria-label="Filter results" value={query} placeholder="Filter loaded rows" onChange={e=>{filter(e.target.value);move(0);select(new Set());notify('')}}/>
   <span className="fine" role="status">{msg||fmt(selection.size||rows.length)+(selection.size?' selected':' matched')}</span>
   {selection.size>0&&<button className="textlink" onClick={()=>{select(new Set());notify('')}}>Clear selection</button>}
   <span className="grow"/>
   {last>0&&<><button className="icon" aria-label="Previous results" disabled={!page} onClick={()=>move(page-1)}><ChevronLeft size={15}/></button>{page+1} / {last+1}<button className="icon" aria-label="Next results" disabled={page===last} onClick={()=>move(page+1)}><ChevronRight size={15}/></button></>}
   <button className="button" onClick={()=>void copy()} disabled={!rows.length}><Copy size={13}/>Copy</button>
   <button className="button" onClick={()=>exportRows('csv')} disabled={!rows.length}><Download size={13}/>CSV</button>
   <button className="button" onClick={()=>exportRows('json')} disabled={!rows.length}><Download size={13}/>JSON</button>
  </div>
  <div className="table-window result-grid" tabIndex={0} aria-label="Loaded query results">
   <table><thead><tr>{result.columns.map((col,i)=><th key={i} scope="col" aria-sort={sort?.col===i?(sort.dir===1?'ascending':'descending'):'none'}>
     <button onClick={()=>{order(sort?.col!==i?{col:i,dir:1}:sort.dir===1?{col:i,dir:-1}:undefined);move(0)}}>{col} {sort?.col===i?(sort.dir===1?'↑':'↓'):<ArrowUpDown size={12}/>}</button></th>)}</tr></thead>
    <tbody>{visible.map(({row,id})=><tr key={id} aria-selected={selection.has(id)}>{row.map((v,i)=>
     <td key={i} className={typeof v==='number'?'number':''}>
      {i===0&&<input type="checkbox" aria-label={'Select row '+(id+1)} checked={selection.has(id)} onChange={()=>{const s=new Set(selection);if(s.has(id))s.delete(id);else s.add(id);select(s);notify('')}}/>}
      {render(v)}
     </td>
    )}</tr>)}</tbody>
   </table>
   {!rows.length&&<Empty text="No matching rows"/>}
  </div>
 </>
})
