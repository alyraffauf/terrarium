import { StrictMode, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  QueryClient,
  QueryClientProvider,
  useQuery,
} from "@tanstack/react-query";
import { Sprout } from "lucide-react";
import { Sandbox } from "./Sandbox";
import { Services } from "./Services";
import { request, type Service } from "./data";
import "@fontsource/instrument-serif/latin-400.css";
import "./style.css";
const client = new QueryClient({
  defaultOptions: {
    queries: { retry: 1, staleTime: 15000, refetchOnWindowFocus: false },
  },
});
function App() {
  const [view, setView] = useState("sandbox");
  const services = useQuery({
    queryKey: ["services"],
    queryFn: ({ signal }) =>
      request<{ services: Service[] }>("/api/services", signal),
    refetchInterval: 30000,
  });
  return (
    <>
      <header>
        <div className="bar">
          <a className="brand" href="./" aria-label="Terrarium home">
            <Sprout size={24} />
            <span>Terrarium</span>
          </a>
          <nav aria-label="Main navigation">
            {[
              { id: "sandbox", text: "Sandbox" },
              { id: "services", text: "Service progress" },
            ].map(({ id, text }) => (
              <button
                aria-current={id === view ? "page" : undefined}
                onClick={() => setView(id)}
                key={id}
              >
                {text}
              </button>
            ))}
          </nav>
        </div>
      </header>
      <main className="workspace">
        {view === "sandbox" ? (
          <Sandbox />
        ) : services.data ? (
          <Services services={services.data.services} />
        ) : (
          <>
            <h1>Service progress</h1>
            <section className="panel" role="status">
              <h2>
                {services.isError
                  ? "Could not load services"
                  : "Loading services…"}
              </h2>
              {services.isError && (
                <>
                  <p>{services.error.message}</p>
                  <button className="btn" onClick={() => services.refetch()}>
                    Try again
                  </button>
                </>
              )}
            </section>
          </>
        )}
      </main>
    </>
  );
}
createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <QueryClientProvider client={client}>
      <App />
    </QueryClientProvider>
  </StrictMode>,
);
