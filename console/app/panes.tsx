import {useEffect,useState} from 'react'

export function usePref(key:string,initial:boolean):readonly [boolean,(value:boolean)=>void]
export function usePref(key:string,initial:number):readonly [number,(value:number)=>void]
export function usePref<T extends boolean|number>(key:string,initial:T){
 const [value,setValue]=useState<T>(initial)
 const id='monolith.'+key
 useEffect(()=>{
  try{
   const stored=JSON.parse(localStorage.getItem(id)??'null')
   if(typeof stored===typeof initial&&(typeof stored!=='number'||Number.isFinite(stored))) setValue(stored)
  }catch{}
 },[id,initial])
 function save(value:T){setValue(value);try{localStorage.setItem(id,JSON.stringify(value))}catch{}}
 return [value,save] as const
}

export function Resize({value,min,max,label,change,vertical,reverse}:{
 value:number;min:number;max:number;label:string;change:(n:number)=>void;vertical?:boolean;reverse?:boolean
}) {
 const sign=reverse?-1:1, coord=(e:{clientX:number;clientY:number})=>vertical?e.clientX:e.clientY
 function move(n:number){change(Math.max(min,Math.min(max,n)))}
 return <div role="separator" aria-label={label} tabIndex={0} aria-orientation={vertical?'vertical':'horizontal'}
   aria-valuemin={min} aria-valuemax={max} aria-valuenow={value} className={'resize '+(vertical?'vertical':'horizontal')}
   onPointerDown={e=>{if(e.button!==0)return;e.preventDefault();e.currentTarget.setPointerCapture(e.pointerId);e.currentTarget.dataset.origin=String(coord(e)-sign*value)}}
   onPointerMove={e=>{if(e.currentTarget.hasPointerCapture(e.pointerId))move(sign*(coord(e)-Number(e.currentTarget.dataset.origin)))}}
   onKeyDown={e=>{
    if(e.key==='Home')move(min)
    else if(e.key==='End')move(max)
    else if(e.key===(vertical?'ArrowRight':'ArrowDown'))move(value+sign*12)
    else if(e.key===(vertical?'ArrowLeft':'ArrowUp'))move(value-sign*12)
    else return
    e.preventDefault()
   }}/>
}
