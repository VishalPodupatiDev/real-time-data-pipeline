#!/usr/bin/env python3
"""
Real-time Data Pipeline Dashboard
Streamlit app to visualize pipeline metrics and data
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import redis
from datetime import datetime, timedelta
import time

# Page configuration
st.set_page_config(
    page_title="Real-time Data Pipeline Dashboard",
    page_icon="🚀",
    layout="wide",
    initial_sidebar_state="expanded"
)

class PipelineDashboard:
    def __init__(self):
        self.postgres_config = {
            'host': 'localhost',
            'port': 5432,
            'database': 'pipeline_db',
            'user': 'pipeline_user',
            'password': 'pipeline_pass'
        }
        self.redis_client = redis.Redis(
            host='localhost',
            port=6379,
            db=0,
            decode_responses=True
        )
    
    def get_postgres_connection(self):
        """Get PostgreSQL connection"""
        try:
            return psycopg2.connect(**self.postgres_config)
        except Exception as e:
            st.error(f"Failed to connect to PostgreSQL: {e}")
            return None
    
    def get_pipeline_metrics(self):
        """Get pipeline metrics from PostgreSQL"""
        conn = self.get_postgres_connection()
        if not conn:
            return pd.DataFrame()
        
        try:
            query = """
            SELECT metric_name, metric_value, metric_timestamp, description
            FROM pipeline_metrics
            ORDER BY metric_timestamp DESC
            """
            df = pd.read_sql(query, conn)
            return df
        except Exception as e:
            st.error(f"Error fetching metrics: {e}")
            return pd.DataFrame()
        finally:
            conn.close()
    
    def get_recent_events(self, limit=100):
        """Get recent processed events"""
        conn = self.get_postgres_connection()
        if not conn:
            return pd.DataFrame()
        
        try:
            query = """
            SELECT user_id, event_type, value, enriched_name, enriched_location,
                   anomaly_flag, event_timestamp, processed_timestamp
            FROM processed_events
            ORDER BY processed_timestamp DESC
            LIMIT %s
            """
            df = pd.read_sql(query, conn, params=(limit,))
            return df
        except Exception as e:
            st.error(f"Error fetching events: {e}")
            return pd.DataFrame()
        finally:
            conn.close()
    
    def get_anomaly_analysis(self):
        """Get anomaly analysis data"""
        conn = self.get_postgres_connection()
        if not conn:
            return pd.DataFrame()
        
        try:
            query = """
            SELECT * FROM anomaly_analysis
            ORDER BY anomaly_count DESC
            LIMIT 20
            """
            df = pd.read_sql(query, conn)
            return df
        except Exception as e:
            st.error(f"Error fetching anomaly analysis: {e}")
            return pd.DataFrame()
        finally:
            conn.close()
    
    def get_user_activity_summary(self):
        """Get user activity summary"""
        conn = self.get_postgres_connection()
        if not conn:
            return pd.DataFrame()
        
        try:
            query = """
            SELECT * FROM user_activity_summary
            ORDER BY total_value DESC
            LIMIT 20
            """
            df = pd.read_sql(query, conn)
            return df
        except Exception as e:
            st.error(f"Error fetching user activity: {e}")
            return pd.DataFrame()
        finally:
            conn.close()
    
    def get_redis_stats(self):
        """Get Redis statistics"""
        try:
            info = self.redis_client.info()
            return {
                'connected_clients': info.get('connected_clients', 0),
                'used_memory_human': info.get('used_memory_human', '0B'),
                'total_commands_processed': info.get('total_commands_processed', 0),
                'keyspace_hits': info.get('keyspace_hits', 0),
                'keyspace_misses': info.get('keyspace_misses', 0)
            }
        except Exception as e:
            st.error(f"Error fetching Redis stats: {e}")
            return {}
    
    def run_dashboard(self):
        """Run the main dashboard"""
        st.title("🚀 Real-time Data Pipeline Dashboard")
        st.markdown("---")
        
        # Sidebar
        st.sidebar.title("Pipeline Controls")
        refresh_rate = st.sidebar.slider("Refresh Rate (seconds)", 5, 60, 10)
        
        if st.sidebar.button("🔄 Refresh Data"):
            st.rerun()
        
        # Auto-refresh
        if st.sidebar.checkbox("Auto-refresh"):
            time.sleep(refresh_rate)
            st.rerun()
        
        # Main content
        col1, col2, col3, col4 = st.columns(4)
        
        # Get metrics
        metrics_df = self.get_pipeline_metrics()
        
        with col1:
            if not metrics_df.empty:
                total_events = metrics_df[metrics_df['metric_name'] == 'total_events_processed']['metric_value'].iloc[0]
                st.metric("Total Events", f"{int(total_events):,}")
        
        with col2:
            if not metrics_df.empty:
                total_value = metrics_df[metrics_df['metric_name'] == 'total_value_processed']['metric_value'].iloc[0]
                st.metric("Total Value", f"${total_value:,.2f}")
        
        with col3:
            if not metrics_df.empty:
                anomaly_count = metrics_df[metrics_df['metric_name'] == 'anomaly_count']['metric_value'].iloc[0]
                st.metric("Anomalies", f"{int(anomaly_count)}")
        
        with col4:
            redis_stats = self.get_redis_stats()
            if redis_stats:
                st.metric("Redis Clients", redis_stats.get('connected_clients', 0))
        
        st.markdown("---")
        
        # Charts section
        col1, col2 = st.columns(2)
        
        with col1:
            st.subheader("📊 Recent Events")
            events_df = self.get_recent_events(50)
            
            if not events_df.empty:
                # Event type distribution
                event_counts = events_df['event_type'].value_counts()
                fig = px.pie(
                    values=event_counts.values,
                    names=event_counts.index,
                    title="Event Type Distribution"
                )
                st.plotly_chart(fig, use_container_width=True)
                
                # Value distribution
                fig = px.histogram(
                    events_df,
                    x='value',
                    nbins=20,
                    title="Event Value Distribution",
                    color='anomaly_flag',
                    color_discrete_map={0: 'blue', 1: 'red'}
                )
                st.plotly_chart(fig, use_container_width=True)
        
        with col2:
            st.subheader("🚨 Anomaly Analysis")
            anomaly_df = self.get_anomaly_analysis()
            
            if not anomaly_df.empty:
                # Top users with anomalies
                fig = px.bar(
                    anomaly_df.head(10),
                    x='enriched_name',
                    y='anomaly_count',
                    title="Top Users with Anomalies",
                    color='avg_anomaly_value'
                )
                st.plotly_chart(fig, use_container_width=True)
                
                # Anomaly value distribution
                fig = px.scatter(
                    anomaly_df,
                    x='avg_anomaly_value',
                    y='max_anomaly_value',
                    size='anomaly_count',
                    hover_data=['enriched_name', 'enriched_location'],
                    title="Anomaly Value Analysis"
                )
                st.plotly_chart(fig, use_container_width=True)
        
        # User activity section
        st.subheader("👥 User Activity Summary")
        user_activity_df = self.get_user_activity_summary()
        
        if not user_activity_df.empty:
            col1, col2 = st.columns(2)
            
            with col1:
                # Top users by total value
                fig = px.bar(
                    user_activity_df.head(10),
                    x='enriched_name',
                    y='total_value',
                    title="Top Users by Total Value",
                    color='anomaly_count'
                )
                st.plotly_chart(fig, use_container_width=True)
            
            with col2:
                # User activity by location
                location_stats = user_activity_df.groupby('enriched_location').agg({
                    'total_events': 'sum',
                    'total_value': 'sum',
                    'anomaly_count': 'sum'
                }).reset_index()
                
                fig = px.scatter(
                    location_stats,
                    x='total_events',
                    y='total_value',
                    size='anomaly_count',
                    hover_data=['enriched_location'],
                    title="Activity by Location"
                )
                st.plotly_chart(fig, use_container_width=True)
        
        # Recent events table
        st.subheader("📋 Recent Events")
        if not events_df.empty:
            # Format the dataframe for display
            display_df = events_df.copy()
            display_df['event_timestamp'] = pd.to_datetime(display_df['event_timestamp']).dt.strftime('%Y-%m-%d %H:%M:%S')
            display_df['processed_timestamp'] = pd.to_datetime(display_df['processed_timestamp']).dt.strftime('%Y-%m-%d %H:%M:%S')
            display_df['anomaly_flag'] = display_df['anomaly_flag'].map({0: 'Normal', 1: '🚨 Anomaly'})
            
            st.dataframe(
                display_df[['user_id', 'enriched_name', 'event_type', 'value', 'anomaly_flag', 'event_timestamp']],
                use_container_width=True
            )
        
        # System status
        st.subheader("🔧 System Status")
        col1, col2 = st.columns(2)
        
        with col1:
            st.write("**PostgreSQL Connection:**")
            if self.get_postgres_connection():
                st.success("✅ Connected")
            else:
                st.error("❌ Disconnected")
        
        with col2:
            st.write("**Redis Connection:**")
            try:
                self.redis_client.ping()
                st.success("✅ Connected")
            except:
                st.error("❌ Disconnected")
        
        # Redis statistics
        if redis_stats:
            st.write("**Redis Statistics:**")
            st.json(redis_stats)

def main():
    """Main function to run the dashboard"""
    dashboard = PipelineDashboard()
    dashboard.run_dashboard()

if __name__ == "__main__":
    main() 