import { useState, useEffect } from 'react';
import { 
  Shield, 
  Activity, 
  Cpu, 
  Network, 
  TrendingUp, 
  AlertTriangle, 
  Clock, 
  Zap, 
  RefreshCw 
} from 'lucide-react';
import { 
  LineChart, 
  Line, 
  XAxis, 
  YAxis, 
  CartesianGrid, 
  Tooltip, 
  ResponsiveContainer 
} from 'recharts';
import './App.css';

interface AggregationItem {
  round: number;
  strategy: string;
  num_updates: number;
  delta_l2: number;
  timestamp: string;
}

interface StatusData {
  peer_id: string;
  role: string;
  state: string;
  round: number;
  p2p_peers_connected: number;
  grpc_client_attached: boolean;
  aggregation_strategy: string;
  uptime_seconds: number;
  aggregation_history: AggregationItem[];
}

const API_BASE = 'http://localhost:8080';

export default function App() {
  const [data, setData] = useState<StatusData | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState<boolean>(true);
  const fetchData = async () => {
    try {
      const res = await fetch(`${API_BASE}/status`);
      if (!res.ok) throw new Error('Daemon status endpoint returned error');
      const json: StatusData = await res.json();
      setData(json);
      setError(null);
    } catch (err: any) {
      setError(err.message || 'Failed to connect to local Go Coordinator microservice');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    fetchData();
    const interval = setInterval(fetchData, 1500);
    return () => clearInterval(interval);
  }, []);

  const formatUptime = (seconds: number) => {
    const m = Math.floor(seconds / 60);
    const s = Math.floor(seconds % 60);
    return `${m}m ${s}s`;
  };

  const getStrategyBadge = (strat: string) => {
    const colors: Record<string, string> = {
      median: 'badge-median',
      cosine: 'badge-cosine',
      trimmed_mean: 'badge-trimmed',
      fedavg: 'badge-fedavg',
    };
    return (
      <span className={`badge ${colors[strat] || 'badge-default'}`}>
        {strat.toUpperCase()}
      </span>
    );
  };

  const getStateColor = (state: string) => {
    switch (state) {
      case 'Aggregating': return 'text-aggregating';
      case 'LocalTraining': return 'text-training';
      case 'SynchronizingWeights': return 'text-syncing';
      default: return 'text-idle';
    }
  };

  return (
    <div className="app-container">
      {/* Background Neon Gradients */}
      <div className="bg-gradient-top"></div>
      <div className="bg-gradient-bottom"></div>

      {/* Header */}
      <header className="app-header">
        <div className="header-brand">
          <div className="brand-logo">
            <Shield className="logo-icon" />
          </div>
          <div>
            <h1>P2P Federated Learning</h1>
            <p className="subtitle">Byzantine-Robust Decentralized Microservice</p>
          </div>
        </div>

        {data && (
          <div className="header-status">
            <span className="pill pill-role">
              <Cpu className="pill-icon" />
              {data.role.toUpperCase()}
            </span>
            <span className="pill pill-peer">
              <Zap className="pill-icon" />
              ID: {data.peer_id.slice(0, 12)}...
            </span>
          </div>
        )}
      </header>

      {error && (
        <div className="error-banner">
          <AlertTriangle className="error-icon" />
          <div className="error-content">
            <h3>Microservice Connection Offline</h3>
            <p>{error}. Please ensure the Go Coordinator daemon is running (`.\daemon.exe -role coordinator`).</p>
          </div>
          <button className="retry-btn" onClick={() => { setLoading(true); fetchData(); }}>
            <RefreshCw className="btn-icon" />
            Retry
          </button>
        </div>
      )}

      {loading && !data && (
        <div className="loading-state">
          <RefreshCw className="loading-spinner" />
          <p>Connecting to P2P FL Coordinator daemon...</p>
        </div>
      )}

      {data && (
        <main className="dashboard-grid">
          {/* Row 1: Metrics Cards */}
          <div className="metrics-row">
            <div className="card metric-card">
              <div className="metric-header">
                <span className="metric-title">Consensus State</span>
                <Activity className="metric-icon icon-cyan" />
              </div>
              <div className={`metric-value ${getStateColor(data.state)}`}>
                <span className="pulse-indicator"></span>
                {data.state}
              </div>
              <p className="metric-desc">Current state machine status of node</p>
            </div>

            <div className="card metric-card">
              <div className="metric-header">
                <span className="metric-title">Training Round</span>
                <TrendingUp className="metric-icon icon-green" />
              </div>
              <div className="metric-value">{data.round}</div>
              <p className="metric-desc">Total completed rounds aggregated</p>
            </div>

            <div className="card metric-card">
              <div className="metric-header">
                <span className="metric-title">Connected P2P Peers</span>
                <Network className="metric-icon icon-purple" />
              </div>
              <div className="metric-value">{data.p2p_peers_connected}</div>
              <p className="metric-desc">Active workers discovered via mDNS</p>
            </div>

            <div className="card metric-card">
              <div className="metric-header">
                <span className="metric-title">Node Uptime</span>
                <Clock className="metric-icon icon-yellow" />
              </div>
              <div className="metric-value">{formatUptime(data.uptime_seconds)}</div>
              <p className="metric-desc">Microservice running duration</p>
            </div>
          </div>

          {/* Row 2: Visual Map & Control Panel */}
          <div className="row-two">
            {/* Network Topology Map */}
            <div className="card map-card">
              <div className="card-header">
                <h2>P2P Network Topology</h2>
                <span className="live-tag">LIVE</span>
              </div>
              <div className="map-container">
                <svg className="network-svg" viewBox="0 0 400 300">
                  {/* Connection Lines */}
                  {data.p2p_peers_connected >= 1 && (
                    <line x1="200" y1="150" x2="80" y2="80" className={`net-line ${data.state === 'Aggregating' ? 'net-line-active' : ''}`} />
                  )}
                  {data.p2p_peers_connected >= 2 && (
                    <line x1="200" y1="150" x2="320" y2="80" className={`net-line ${data.state === 'Aggregating' ? 'net-line-active' : ''}`} />
                  )}
                  {data.grpc_client_attached && (
                    <line x1="200" y1="150" x2="200" y2="250" className="net-line net-line-grpc" />
                  )}

                  {/* Central Coordinator Node */}
                  <g className="node-group">
                    <circle cx="200" cy="150" r="28" className="node-circle node-coord" />
                    <text x="200" y="154" textAnchor="middle" className="node-text">COOR</text>
                  </g>

                  {/* Worker 1 Node */}
                  {data.p2p_peers_connected >= 1 && (
                    <g className="node-group">
                      <circle cx="80" cy="80" r="22" className="node-circle node-worker" />
                      <text x="80" y="84" textAnchor="middle" className="node-text">WORK1</text>
                    </g>
                  )}

                  {/* Worker 2 Node */}
                  {data.p2p_peers_connected >= 2 && (
                    <g className="node-group">
                      <circle cx="320" cy="80" r="22" className="node-circle node-worker node-malicious" />
                      <text x="320" y="84" textAnchor="middle" className="node-text">POIS</text>
                    </g>
                  )}

                  {/* Local ML client node */}
                  {data.grpc_client_attached && (
                    <g className="node-group">
                      <circle cx="200" cy="250" r="20" className="node-circle node-ml-client" />
                      <text x="200" y="254" textAnchor="middle" className="node-text">PYML</text>
                    </g>
                  )}
                </svg>

                <div className="map-legend">
                  <span className="legend-item"><span className="legend-dot dot-coord"></span> Coordinator</span>
                  <span className="legend-item"><span className="legend-dot dot-worker"></span> Worker (Honest)</span>
                  <span className="legend-item"><span className="legend-dot dot-malicious"></span> Worker (Poisoner)</span>
                  <span className="legend-item"><span className="legend-dot dot-ml"></span> Local ML Trainer</span>
                </div>
              </div>
            </div>

            {/* Control Panel */}
            <div className="card control-card">
              <div className="card-header">
                <h2>Microservice Control</h2>
              </div>
              <div className="control-content">
                <div className="control-section">
                  <label className="section-label">Active Aggregation Defense</label>
                  <p className="section-desc">Byzantine fault-tolerance protocol to neutralize poisoning updates.</p>
                  
                  <div className="strategy-display-box">
                    <span className="label">Selected Algorithm:</span>
                    {getStrategyBadge(data.aggregation_strategy)}
                  </div>
                  
                  <div className="strategy-desc-panel">
                    {data.aggregation_strategy === 'median' && (
                      <p><strong>Coordinate-Wise Median:</strong> Discards extreme outlier weights completely. Highly robust against arbitrary values submitted by compromised nodes.</p>
                    )}
                    {data.aggregation_strategy === 'cosine' && (
                      <p><strong>Cosine Anomaly Filtering:</strong> Rejects weight gradients that point in directions opposite to the robust median consensus direction.</p>
                    )}
                    {data.aggregation_strategy === 'trimmed_mean' && (
                      <p><strong>Trimmed Mean:</strong> Discards top and bottom 20% of weights at each coordinate, then averages the remainder.</p>
                    )}
                    {data.aggregation_strategy === 'fedavg' && (
                      <p className="text-warning"><strong>Standard FedAvg:</strong> Simple weighted average. Vulnerable to poisoning; a single malicious node can destroy model weights.</p>
                    )}
                  </div>
                </div>

                <div className="control-section border-top">
                  <label className="section-label">Integration & Microservices</label>
                  <div className="integration-status">
                    <div className="status-indicator-row">
                      <span className="label">gRPC Client Attached:</span>
                      <span className={`status-indicator ${data.grpc_client_attached ? 'status-ok' : 'status-err'}`}>
                        {data.grpc_client_attached ? 'CONNECTED (PyTorch/Go)' : 'DISCONNECTED'}
                      </span>
                    </div>
                    <div className="status-indicator-row">
                      <span className="label">REST Metrics API:</span>
                      <span className="status-indicator status-ok">ONLINE (:8080)</span>
                    </div>
                  </div>
                </div>
              </div>
            </div>
          </div>

          {/* Row 3: Convergence Charts & History */}
          <div className="row-three">
            {/* Chart: Model Convergence */}
            <div className="card chart-card">
              <div className="card-header">
                <h2>Model Convergence (L2 Norm Delta)</h2>
              </div>
              <div className="chart-container">
                {data.aggregation_history.length === 0 ? (
                  <div className="empty-chart-state">
                    <p>No aggregation history recorded yet. Waiting for round 1 completion...</p>
                  </div>
                ) : (
                  <ResponsiveContainer width="100%" height={230}>
                    <LineChart data={data.aggregation_history}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#222" />
                      <XAxis dataKey="round" stroke="#666" name="Round" />
                      <YAxis stroke="#666" name="Delta Change" />
                      <Tooltip contentStyle={{ backgroundColor: '#111', borderColor: '#333', color: '#fff' }} />
                      <Line type="monotone" dataKey="delta_l2" stroke="#00e5ff" strokeWidth={2.5} dot={{ fill: '#00e5ff', r: 5 }} activeDot={{ r: 8 }} />
                    </LineChart>
                  </ResponsiveContainer>
                )}
              </div>
            </div>

            {/* Aggregation Rounds History List */}
            <div className="card history-card">
              <div className="card-header">
                <h2>Aggregation History Log</h2>
              </div>
              <div className="history-list-container">
                {data.aggregation_history.length === 0 ? (
                  <div className="empty-history-state">
                    <p>Waiting for edge nodes to submit training updates...</p>
                  </div>
                ) : (
                  <table className="history-table">
                    <thead>
                      <tr>
                        <th>Round</th>
                        <th>Defense Strategy</th>
                        <th>Updates Aggregated</th>
                        <th>Model Delta (L2)</th>
                      </tr>
                    </thead>
                    <tbody>
                      {data.aggregation_history.slice().reverse().map((item, idx) => (
                        <tr key={idx}>
                          <td><strong>Round #{item.round}</strong></td>
                          <td>{getStrategyBadge(item.strategy)}</td>
                          <td>{item.num_updates} updates</td>
                          <td><span className="font-mono text-cyan">{item.delta_l2.toFixed(5)}</span></td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                )}
              </div>
            </div>
          </div>
        </main>
      )}
    </div>
  );
}
