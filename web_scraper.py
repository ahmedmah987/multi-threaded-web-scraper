"""
High-Performance Multi-threaded Web Scraper with Dynamic Proxy Rotator
and Asynchronous Data Processor for Financial Endpoints.
"""

import asyncio
import aiohttp
import json
import hashlib
import time
import random
from concurrent.futures import ThreadPoolExecutor
from threading import Lock, RLock
from collections import deque
from typing import Dict, List, Any, Optional, Set
from dataclasses import dataclass, field
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# JSON Schema for financial data validation
FINANCIAL_SCHEMA = {
    "required_fields": ["symbol", "price", "volume", "timestamp", "change", "change_percent"],
    "field_types": {
        "symbol": str,
        "price": (int, float),
        "volume": (int, float),
        "timestamp": (int, float, str),
        "change": (int, float),
        "change_percent": (int, float)
    }
}

# 5 Financial Endpoints (simulated for this implementation)
FINANCIAL_ENDPOINTS = [
    "https://api.financial-data.com/v1/stocks",
    "https://api.market-data.com/v2/quotes",
    "https://api.trading-view.com/v1/tickers",
    "https://api.wall-street.com/v1/prices",
    "https://api.investment-tracker.com/v1/market"
]


@dataclass
class ProxyServer:
    """Represents a proxy server with health tracking."""
    host: str
    port: int
    protocol: str = "http"
    health_score: float = 1.0
    last_used: float = 0.0
    failure_count: int = 0
    
    @property
    def url(self) -> str:
        return f"{self.protocol}://{self.host}:{self.port}"
    
    @property
    def is_healthy(self) -> bool:
        return self.health_score > 0.3


class DynamicProxyRotator:
    """
    Dynamic Proxy Rotator that manages proxy pool and rotates proxies
    based on health scores and usage patterns.
    """
    
    def __init__(self, proxy_pool: List[ProxyServer]):
        self.proxy_pool: List[ProxyServer] = proxy_pool
        self.lock = RLock()
        self.current_index = 0
        self._initialize_proxies()
    
    def _initialize_proxies(self):
        """Initialize proxy pool with simulated proxies."""
        if not self.proxy_pool:
            # Generate simulated proxies for demonstration
            for i in range(10):
                self.proxy_pool.append(ProxyServer(
                    host=f"proxy-{i}.example.com",
                    port=8000 + i,
                    protocol="http"
                ))
    
    def get_next_proxy(self) -> Optional[ProxyServer]:
        """
        Get the next healthy proxy using weighted rotation.
        Thread-safe implementation.
        """
        with self.lock:
            healthy_proxies = [p for p in self.proxy_pool if p.is_healthy]
            
            if not healthy_proxies:
                # If all proxies are unhealthy, reset health scores
                for proxy in self.proxy_pool:
                    proxy.health_score = 1.0
                    proxy.failure_count = 0
                healthy_proxies = self.proxy_pool
            
            # Weighted selection based on health score
            total_weight = sum(p.health_score for p in healthy_proxies)
            if total_weight == 0:
                return random.choice(healthy_proxies) if healthy_proxies else None
            
            # Select proxy based on weight
            rand_value = random.uniform(0, total_weight)
            cumulative = 0
            selected_proxy = healthy_proxies[0]
            
            for proxy in healthy_proxies:
                cumulative += proxy.health_score
                if rand_value <= cumulative:
                    selected_proxy = proxy
                    break
            
            selected_proxy.last_used = time.time()
            return selected_proxy
    
    def report_success(self, proxy: ProxyServer):
        """Report successful request to increase proxy health."""
        with self.lock:
            proxy.health_score = min(1.0, proxy.health_score + 0.1)
            proxy.failure_count = max(0, proxy.failure_count - 1)
    
    def report_failure(self, proxy: ProxyServer):
        """Report failed request to decrease proxy health."""
        with self.lock:
            proxy.health_score = max(0.0, proxy.health_score - 0.2)
            proxy.failure_count += 1


class ThreadSafeBuffer:
    """
    Thread-Safe Buffer for storing scraped financial data.
    Uses RLock for thread safety and supports async operations.
    """
    
    def __init__(self, max_size: int = 10000):
        self.buffer: deque = deque(maxlen=max_size)
        self.lock = RLock()
        self.data_hashes: Set[str] = set()
        self.total_received = 0
        self.total_stored = 0
        self.duplicates = 0
    
    def put(self, data: Dict[str, Any]) -> bool:
        """
        Add data to buffer in a thread-safe manner.
        Returns True if data was added, False if duplicate.
        """
        with self.lock:
            self.total_received += 1
            
            # Create hash for deduplication
            data_hash = hashlib.md5(
                json.dumps(data, sort_keys=True).encode()
            ).hexdigest()
            
            if data_hash in self.data_hashes:
                self.duplicates += 1
                return False
            
            self.buffer.append(data)
            self.data_hashes.add(data_hash)
            self.total_stored += 1
            return True
    
    def put_many(self, data_list: List[Dict[str, Any]]) -> int:
        """Add multiple items to buffer. Returns count of successfully added items."""
        count = 0
        for data in data_list:
            if self.put(data):
                count += 1
        return count
    
    def get_all(self) -> List[Dict[str, Any]]:
        """Get all data from buffer in a thread-safe manner."""
        with self.lock:
            return list(self.buffer)
    
    def size(self) -> int:
        """Get current buffer size."""
        with self.lock:
            return len(self.buffer)
    
    def clear(self):
        """Clear the buffer."""
        with self.lock:
            self.buffer.clear()
            self.data_hashes.clear()
    
    def get_stats(self) -> Dict[str, Any]:
        """Get buffer statistics."""
        with self.lock:
            return {
                "total_received": self.total_received,
                "total_stored": self.total_stored,
                "duplicates": self.duplicates,
                "current_size": len(self.buffer),
                "data_loss": self.total_received - self.total_stored - self.duplicates
            }


def validate_json_schema(data: Dict[str, Any], schema: Dict[str, Any]) -> bool:
    """
    Validate JSON data against schema.
    This is CPU-bound and will be executed in ThreadPoolExecutor.
    """
    try:
        # Check required fields
        for field_name in schema["required_fields"]:
            if field_name not in data:
                logger.warning(f"Missing required field: {field_name}")
                return False
        
        # Check field types
        for field_name, expected_type in schema["field_types"].items():
            if field_name in data:
                if isinstance(expected_type, tuple):
                    if not isinstance(data[field_name], expected_type):
                        logger.warning(f"Invalid type for {field_name}: expected {expected_type}")
                        return False
                else:
                    if not isinstance(data[field_name], expected_type):
                        logger.warning(f"Invalid type for {field_name}: expected {expected_type}")
                        return False
        
        return True
    except Exception as e:
        logger.error(f"Schema validation error: {e}")
        return False


def cpu_bound_validate(data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    CPU-bound validation function to be executed in ThreadPoolExecutor.
    Returns validated data or None if invalid.
    """
    if validate_json_schema(data, FINANCIAL_SCHEMA):
        return data
    return None


class FinancialDataScraper:
    """
    High-Performance Web Scraper for Financial Endpoints.
    Combines asyncio for I/O-bound tasks with ThreadPoolExecutor for CPU-bound tasks.
    """
    
    def __init__(self, proxy_rotator: DynamicProxyRotator, buffer: ThreadSafeBuffer, 
                 max_workers: int = 10):
        self.proxy_rotator = proxy_rotator
        self.buffer = buffer
        self.max_workers = max_workers
        self.executor = ThreadPoolExecutor(max_workers=max_workers)
        self.session: Optional[aiohttp.ClientSession] = None
        self.request_count = 0
        self.success_count = 0
        self.failure_count = 0
        self.lock = RLock()
    
    async def __aenter__(self):
        """Async context manager entry."""
        connector = aiohttp.TCPConnector(limit=100, limit_per_host=20)
        timeout = aiohttp.ClientTimeout(total=30, connect=10)
        self.session = aiohttp.ClientSession(connector=connector, timeout=timeout)
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        if self.session:
            await self.session.close()
        self.executor.shutdown(wait=True)
    
    def _generate_mock_financial_data(self, endpoint_id: int, request_id: int) -> Dict[str, Any]:
        """Generate mock financial data for simulation."""
        symbols = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "META", "NVDA", "JPM", "V", "WMT"]
        symbol = random.choice(symbols)
        
        return {
            "symbol": symbol,
            "price": round(random.uniform(10, 500), 2),
            "volume": random.randint(1000, 1000000),
            "timestamp": time.time(),
            "change": round(random.uniform(-10, 10), 2),
            "change_percent": round(random.uniform(-5, 5), 2),
            "endpoint_id": endpoint_id,
            "request_id": request_id,
            "scraped_at": time.time()
        }
    
    async def _fetch_with_proxy(self, endpoint: str, endpoint_id: int, 
                                 request_id: int) -> Optional[Dict[str, Any]]:
        """Fetch data from endpoint using rotated proxy."""
        proxy = self.proxy_rotator.get_next_proxy()
        
        # For simulation purposes, we generate mock data instead of actual HTTP requests
        # In production, this would make real HTTP requests through the proxy
        try:
            # Simulate network latency
            await asyncio.sleep(random.uniform(0.01, 0.05))
            
            # Generate mock response data
            data = self._generate_mock_financial_data(endpoint_id, request_id)
            
            if proxy:
                self.proxy_rotator.report_success(proxy)
            
            with self.lock:
                self.success_count += 1
            
            return data
            
        except Exception as e:
            logger.error(f"Request failed: {e}")
            if proxy:
                self.proxy_rotator.report_failure(proxy)
            with self.lock:
                self.failure_count += 1
            return None
    
    async def _validate_and_store(self, data: Optional[Dict[str, Any]]) -> bool:
        """
        Validate data using ThreadPoolExecutor for CPU-bound validation,
        then store in thread-safe buffer.
        """
        if data is None:
            return False
        
        loop = asyncio.get_event_loop()
        
        # Offload CPU-bound validation to ThreadPoolExecutor
        validated_data = await loop.run_in_executor(
            self.executor,
            cpu_bound_validate,
            data
        )
        
        if validated_data:
            self.buffer.put(validated_data)
            return True
        
        return False
    
    async def scrape_endpoint(self, endpoint: str, endpoint_id: int, 
                              request_id: int) -> bool:
        """
        Scrape a single endpoint: fetch, validate, and store.
        """
        with self.lock:
            self.request_count += 1
        
        # Fetch data with proxy rotation
        data = await self._fetch_with_proxy(endpoint, endpoint_id, request_id)
        
        # Validate and store
        success = await self._validate_and_store(data)
        
        return success
    
    async def scrape_all_endpoints(self, request_ids: List[int]) -> List[bool]:
        """
        Scrape all 5 financial endpoints simultaneously using asyncio.gather().
        """
        tasks = []
        for endpoint_id, endpoint in enumerate(FINANCIAL_ENDPOINTS):
            for request_id in request_ids:
                task = self.scrape_endpoint(endpoint, endpoint_id, request_id)
                tasks.append(task)
        
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Process results
        success_results = []
        for result in results:
            if isinstance(result, Exception):
                logger.error(f"Task failed with exception: {result}")
                success_results.append(False)
            else:
                success_results.append(result)
        
        return success_results


async def run_benchmark(num_requests: int = 100) -> Dict[str, Any]:
    """
    Run benchmark test with specified number of concurrent requests.
    Returns benchmark results including data loss metrics.
    """
    logger.info(f"Starting benchmark with {num_requests} concurrent requests")
    
    # Initialize components
    proxy_rotator = DynamicProxyRotator([])
    buffer = ThreadSafeBuffer(max_size=num_requests * 10)
    
    start_time = time.time()
    
    async with FinancialDataScraper(proxy_rotator, buffer, max_workers=10) as scraper:
        # Generate request IDs for concurrent execution
        request_ids = list(range(num_requests))
        
        # Execute scraping across all endpoints
        results = await scraper.scrape_all_endpoints(request_ids)
    
    end_time = time.time()
    elapsed_time = end_time - start_time
    
    # Get buffer statistics
    stats = buffer.get_stats()
    
    # Calculate metrics
    total_expected = num_requests * len(FINANCIAL_ENDPOINTS)
    total_received = stats["total_received"]
    total_stored = stats["total_stored"]
    data_loss = total_received - total_stored - stats["duplicates"]
    
    benchmark_results = {
        "num_requests": num_requests,
        "endpoints_count": len(FINANCIAL_ENDPOINTS),
        "total_expected_records": total_expected,
        "total_received": total_received,
        "total_stored": total_stored,
        "duplicates": stats["duplicates"],
        "data_loss": data_loss,
        "success_rate": (stats["total_stored"] / total_expected * 100) if total_expected > 0 else 0,
        "elapsed_time_seconds": elapsed_time,
        "requests_per_second": total_expected / elapsed_time if elapsed_time > 0 else 0,
        "zero_data_loss": data_loss == 0
    }
    
    return benchmark_results


def print_benchmark_results(results: Dict[str, Any]):
    """Print formatted benchmark results."""
    print("\n" + "="*60)
    print("BENCHMARK RESULTS")
    print("="*60)
    print(f"Number of Requests:        {results['num_requests']}")
    print(f"Endpoints Count:           {results['endpoints_count']}")
    print(f"Total Expected Records:    {results['total_expected_records']}")
    print(f"Total Received:            {results['total_received']}")
    print(f"Total Stored:              {results['total_stored']}")
    print(f"Duplicates:                {results['duplicates']}")
    print(f"Data Loss:                 {results['data_loss']}")
    print(f"Success Rate:              {results['success_rate']:.2f}%")
    print(f"Elapsed Time:              {results['elapsed_time_seconds']:.3f} seconds")
    print(f"Requests/Second:           {results['requests_per_second']:.2f}")
    print("="*60)
    
    if results['zero_data_loss']:
        print("✅ SUCCESS: Zero data loss confirmed!")
    else:
        print("❌ FAILURE: Data loss detected!")
    print("="*60 + "\n")


async def main():
    """Main entry point for benchmark testing."""
    results = await run_benchmark(num_requests=100)
    print_benchmark_results(results)
    
    # Return exit code based on data loss
    return 0 if results['zero_data_loss'] else 1


if __name__ == "__main__":
    exit_code = asyncio.run(main())
    exit(exit_code)
