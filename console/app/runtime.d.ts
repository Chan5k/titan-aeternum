// Next uses the web-platform names, but Node 24 exports the matching option types from node:url.
// Monaco's declaration still uses the pre-React-19 JSX.Element name; preserve the React 19 shape.
import type {JSX as ReactJSX} from 'react'
declare global {
  type URLPatternInput=string|URLPatternInit
  type URLPatternOptions=import('node:url').URLPatternOptions
  namespace JSX { type Element=ReactJSX.Element }
}