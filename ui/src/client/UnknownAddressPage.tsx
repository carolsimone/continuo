import { Link, useLocation } from 'react-router';
import PageHeader from './PageHeader';

// UnknownAddressPage is the page of every address no other route takes: it says
// that continuo has no such page, names the address and links to the dashboard.
export default function UnknownAddressPage() {
  const { pathname } = useLocation();
  return (
    <div className="page">
      <PageHeader>
        <div className="detail-page-title">Page not found</div>
      </PageHeader>
      <main className="page-content">
        <div className="graph-empty-state">
          <p className="graph-empty-title">This page does not exist.</p>
          <p className="graph-empty-copy">continuo has no page at <code>{pathname}</code>.</p>
          <Link className="btn btn--secondary" to="/">Go to the dashboard</Link>
        </div>
      </main>
    </div>
  );
}
