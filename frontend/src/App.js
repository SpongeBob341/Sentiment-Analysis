import React, { useState, useEffect } from 'react';
import './App.css';

function App() {
  const [historicalPosts, setHistoricalPosts] = useState([]);
  const [livePosts, setLivePosts] = useState([]);
  const [historicalLoading, setHistoricalLoading] = useState(true);
  const [liveLoading, setLiveLoading] = useState(true);
  const [historicalError, setHistoricalError] = useState(null);
  const [liveError, setLiveError] = useState(null);

  // Effect for Historical Data (from PostgreSQL)
  useEffect(() => {
    fetch('http://localhost:8000/reddit-sentiment')
      .then(response => {
        if (!response.ok) {
          throw new Error(`HTTP error! status: ${response.status}`);
        }
        return response.json();
      })
      .then(data => {
        setHistoricalPosts(data);
        setHistoricalLoading(false);
      })
      .catch(error => {
        setHistoricalError(error);
        setHistoricalLoading(false);
      });
  }, []);

  // Effect for Live Feed Data (from Redis)
  useEffect(() => {
    const fetchLiveFeed = () => {
      fetch('http://localhost:8000/api/live')
        .then(response => {
          if (!response.ok) {
            throw new Error(`HTTP error! status: ${response.status}`);
          }
          return response.json();
        })
        .then(data => {
          setLivePosts(data);
          setLiveLoading(false);
        })
        .catch(error => {
          setLiveError(error);
          setLiveLoading(false);
        });
    };

    fetchLiveFeed(); // Fetch immediately on mount
    const intervalId = setInterval(fetchLiveFeed, 5000); // Poll every 5 seconds

    return () => clearInterval(intervalId); // Cleanup on unmount
  }, []);

  return (
    <div className="App">
      <header className="App-header">
        <h1>Reddit Sentiment Analysis</h1>

        {/* Live Feed Section */}
        <div className="feed-section">
          <h2>Live Feed (from Redis)</h2>
          {liveLoading ? (
            <p>Loading live feed...</p>
          ) : liveError ? (
            <p>Error loading live feed: {liveError.message}</p>
          ) : livePosts.length === 0 ? (
            <p>No live posts yet. Run the collector to start the feed.</p>
          ) : (
            <div className="posts-container">
              {livePosts.map(post => (
                <div key={post.id} className="post-card live-card">
                  <h3>{post.title}</h3>
                  <p>Sentiment: <strong>{post.sentiment}</strong></p>
                  <p>Created: {new Date(post.created_at).toLocaleString()}</p>
                </div>
              ))}
            </div>
          )}
        </div>

        {/* Historical Feed Section */}
        <div className="feed-section">
          <h2>Historical Data (from PostgreSQL)</h2>
          {historicalLoading ? (
            <p>Loading historical data...</p>
          ) : historicalError ? (
            <p>Error loading historical data: {historicalError.message}</p>
          ) : historicalPosts.length === 0 ? (
            <p>No historical posts found. Run the collector to populate the database.</p>
          ) : (
            <div className="posts-container">
              {historicalPosts.map(post => (
                <div key={post.id} className="post-card historical-card">
                  <h3>{post.title}</h3>
                  <p>Sentiment: <strong>{post.sentiment}</strong></p>
                  <p>Created: {new Date(post.created_at).toLocaleString()}</p>
                </div>
              ))}
            </div>
          )}
        </div>
      </header>
    </div>
  );
}

export default App;
