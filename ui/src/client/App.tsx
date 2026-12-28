import { useEffect, useState } from 'react';
import { BrowserRouter, Routes, Route } from 'react-router';
import DashboardPage from './DashboardPage';
import DetailPage from './DetailPage';
import NodeDetailPage from './NodeDetailPage';
import ReleaseDetailPage from './ReleaseDetailPage';
import RouteErrorBoundary from './RouteErrorBoundary';
import RunRedirect from './RunRedirect';
import UnknownAddressPage from './UnknownAddressPage';
import ReleaseCheckDetailPage from './ReleaseCheckDetailPage';
import WorkersPage from './WorkersPage';
import ChatContainer from './chat/ChatContainer';
import { useAuth } from './auth/useAuth';
import { AuthContext } from './auth/AuthContext';
import SignInPage from './auth/SignInPage';
import MaintenanceBanner from './MaintenanceBanner';

export default function App() {
  const auth = useAuth();
  const [chatEnabled, setChatEnabled] = useState(false);
  const [maintenance, setMaintenance] = useState(false);

  // The chat bridge is attached server-side only when CHAT_BRIDGE_ENABLED is
  // set; read the flag after authentication so production (bridge off, or a
  // viewer-role user) never opens a socket the server would refuse.
  useEffect(() => {
    if (auth.status !== 'authenticated') return;
    fetch('/api/features')
      .then((r) => (r.ok ? r.json() : { chatBridgeEnabled: false, maintenance: false }))
      .then((d) => {
        setChatEnabled(Boolean(d.chatBridgeEnabled));
        setMaintenance(Boolean(d.maintenance));
      })
      .catch(() => {
        setChatEnabled(false);
        setMaintenance(false);
      });
  }, [auth.status]);

  if (auth.status === 'loading') return null;
  if (auth.status === 'unauthenticated') return <SignInPage />;

  return (
    <AuthContext.Provider value={auth.user}>
      {/* A page draws its new address at once, not when React has the time: the address holds
          the text of an input and the view on screen, and the next key press or click has to
          meet what the one before it changed. */}
      <BrowserRouter useTransitions={false}>
        <div className="app-shell">
          <div className="app-shell__main">
            {maintenance && <MaintenanceBanner />}
            <RouteErrorBoundary>
              <Routes>
                <Route path="/" element={<DashboardPage />} />
                <Route path="/schedule/:name" element={<DetailPage />} />
                <Route path="/schedule/:name/latest" element={<DetailPage mode="latest" />} />
                <Route path="/node/:fqn" element={<NodeDetailPage />} />
                <Route path="/run/:id" element={<RunRedirect />} />
                <Route path="/releases/:id" element={<ReleaseDetailPage />} />
                <Route path="/release-checks/:id" element={<ReleaseCheckDetailPage />} />
                <Route path="/workers" element={<WorkersPage />} />
                <Route path="*" element={<UnknownAddressPage />} />
              </Routes>
            </RouteErrorBoundary>
          </div>
          {chatEnabled && auth.user.role === 'operator' && <ChatContainer />}
        </div>
      </BrowserRouter>
    </AuthContext.Provider>
  );
}
