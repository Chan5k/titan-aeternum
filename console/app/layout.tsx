import type { Metadata } from "next";
import "@fontsource-variable/inter/index.css";
import "@fontsource-variable/jetbrains-mono/index.css";
import "./theme.css";
export const metadata: Metadata = { icons:{icon:'/titan.svg'},title:"TITAN / Monolith",description:"Inspect your local TITAN database cluster." };
export default function Layout({children}:{children:React.ReactNode}) {
 return <html lang="en"><body>{children}</body></html>;
}
