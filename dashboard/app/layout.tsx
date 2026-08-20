import "./styles.css";
import {headers} from "next/headers";
export const metadata={title:"ChronicleX Flight Recorder",description:"Causal replay and invariant evidence"};
export default async function Layout({children}:{children:React.ReactNode}){await headers();return <html lang="en" suppressHydrationWarning><body>{children}</body></html>}
