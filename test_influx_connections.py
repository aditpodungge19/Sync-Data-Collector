#!/usr/bin/env python3
"""
Test connections to all InfluxDB sites defined in .env file.

This script will:
1. Load environment variables from .env
2. Test connection to each site server
3. List available buckets
4. Perform a test query on each bucket
5. Show connection status and query results
"""

import os
import sys
from datetime import datetime, timedelta
from dotenv import load_dotenv
from influxdb_client import InfluxDBClient
from influxdb_client.client.exceptions import InfluxDBError

# Load environment variables
load_dotenv()

class InfluxTester:
    def __init__(self):
        self.servers = self._load_servers()
    
    def _load_servers(self):
        """Load server configurations from environment variables."""
        servers = []
        server_ids = set()
        
        # Find all server configurations
        for key in os.environ:
            if key.startswith('SERVER_') and key.endswith('_URL'):
                # Extract server ID (e.g., 'SITE_A' from 'SERVER_SITE_A_URL')
                server_id = key[7:-4]  # Remove 'SERVER_' and '_URL'
                server_ids.add(server_id)
        
        # Process each server
        for server_id in server_ids:
            url = os.getenv(f'SERVER_{server_id}_URL')
            token = os.getenv(f'SERVER_{server_id}_TOKEN')
            org = os.getenv(f'SERVER_{server_id}_ORG')
            
            # Find all buckets for this server
            buckets = []
            for key in os.environ:
                if key.startswith(f'SERVER_{server_id}_BUCKET'):
                    # Handle both BUCKET and BUCKET_X formats
                    if key == f'SERVER_{server_id}_BUCKET':
                        bucket_name = os.getenv(key)
                        buckets.append(bucket_name)
                    elif key.startswith(f'SERVER_{server_id}_BUCKET_'):
                        bucket_name = os.getenv(key)
                        if bucket_name:  # Only add if not empty
                            buckets.append(bucket_name)
            
            if url and token and org:
                servers.append({
                    'id': server_id,
                    'url': url,
                    'token': token,
                    'org': org,
                    'buckets': buckets
                })
        
        return servers
    
    def test_connection(self, server):
        """Test connection to a single InfluxDB server."""
        print(f"\n{'='*80}")
        print(f"Testing connection to {server['id']}...")
        print(f"URL: {server['url']}")
        print(f"Org: {server['org']}")
        
        try:
            # Test connection
            with InfluxDBClient(
                url=server['url'],
                token=server['token'],
                org=server['org'],
                timeout=10_000
            ) as client:
                # Test connection by listing all buckets
                buckets_api = client.buckets_api()
                all_buckets = {b.name for b in buckets_api.find_buckets().buckets}
                
                print(f"✅ Connection successful!")
                
                # Check configured buckets
                print("\nConfigured buckets:")
                for bucket in server.get('buckets', []):
                    status = "✅" if bucket in all_buckets else "❌ (Not found)"
                    print(f"  {status} {bucket}")
                
                # Show all available buckets (first 10)
                print("\nAvailable buckets (first 10):")
                for i, bucket in enumerate(sorted(all_buckets)[:10]):
                    print(f"  {i+1}. {bucket}")
                if len(all_buckets) > 10:
                    print(f"  ... and {len(all_buckets) - 10} more")
                
                # Test query on first configured bucket that exists
                for bucket in server.get('buckets', []):
                    if bucket in all_buckets:
                        self._test_query(client, server['org'], bucket)
                        break
                else:
                    print("\nNo configured buckets found, testing with first available bucket...")
                    if all_buckets:
                        first_bucket = next(iter(sorted(all_buckets)))
                        self._test_query(client, server['org'], first_bucket)
                
                return True
                
        except Exception as e:
            print(f"❌ Connection failed: {str(e)}")
            return False
    
    def _test_query(self, client, org, bucket, measurement=None):
        """Run a test query on the specified bucket."""
        print(f"\nRunning test query on bucket: {bucket}")
        
        try:
            query_api = client.query_api()
            
            # Try to find a measurement if not specified
            if not measurement:
                measurement_query = f'''
                import "influxdata/influxdb/schema"
                schema.measurements(bucket: "{bucket}")
                |> limit(n: 1)
                '''
                
                measurement_result = query_api.query(org=org, query=measurement_query)
                if measurement_result and len(measurement_result) > 0:
                    for record in measurement_result[0].records:
                        if '_value' in record.values:
                            measurement = record['_value']
                            print(f"  Found measurement: {measurement}")
                            break
            
            # Build query based on available data
            if measurement:
                query = f'''
                from(bucket: "{bucket}")
                  |> range(start: -1h)
                  |> filter(fn: (r) => r._measurement == "{measurement}")
                  |> limit(n: 1)
                '''
            else:
                query = f'''
                from(bucket: "{bucket}")
                  |> range(start: -1h)
                  |> filter(fn: (r) => true)
                  |> limit(n: 1)
                '''
            
            print(f"Executing query:\n{query.strip()}")
            
            result = query_api.query(org=org, query=query)
            
            if not result:
                print("  No data found in the last hour")
                return
                
            # Show first record
            for table in result[:1]:  # Only show first table
                print("\nSample record:")
                for record in table.records[:1]:  # Only show first record
                    print(f"  Time: {record.get_time()}")
                    print(f"  Measurement: {record.get_measurement() or 'N/A'}")
                    print(f"  Field: {record.get_field() or 'N/A'}")
                    print(f"  Value: {record.get_value()}")
                    # Print non-empty tags
                    tags = {k: v for k, v in record.values.items() 
                            if k not in ['result', 'table', '_start', '_stop', '_time', '_value', '_field', '_measurement'] 
                            and v is not None}
                    if tags:
                        print(f"  Tags: {tags}")
        
        except Exception as e:
            print(f"  ❌ Query failed: {str(e)}")

def main():
    print("InfluxDB Connection Tester")
    print("=" * 80)
    
    tester = InfluxTester()
    
    if not tester.servers:
        print("No InfluxDB server configurations found in .env file.")
        print("Please make sure you have SERVER_*_URL, SERVER_*_TOKEN, and SERVER_*_ORG variables set.")
        print("Example:")
        print("  SERVER_SITE_A_URL=http://10.10.10.14:8086")
        print("  SERVER_SITE_A_TOKEN=your-token")
        print("  SERVER_SITE_A_ORG=myorg")
        print("  SERVER_SITE_A_BUCKET=site_a_monitoring")
        return
    
    print(f"Found {len(tester.servers)} server(s) in configuration")
    
    success_count = 0
    for server in tester.servers:
        if tester.test_connection(server):
            success_count += 1
    
    print("\n" + "="*80)
    print(f"Test completed: {success_count}/{len(tester.servers)} servers connected successfully")
    print("="*80)

if __name__ == "__main__":
    main()
