"""
Benchmark Test for Multi-threaded Web Scraper.
Runs 100 concurrent requests and verifies zero data loss.
"""

import asyncio
import sys
import time
from typing import Dict, Any

# Import from web_scraper module
from web_scraper import (
    run_benchmark,
    print_benchmark_results,
    FINANCIAL_ENDPOINTS
)


async def run_comprehensive_benchmark() -> Dict[str, Any]:
    """
    Run comprehensive benchmark test with 100 concurrent requests.
    Returns test results including pass/fail status.
    """
    print("\n" + "="*70)
    print("COMPREHENSIVE BENCHMARK TEST")
    print("Multi-threaded Web Scraper with Dynamic Proxy Rotator")
    print("="*70)
    
    # Test parameters
    num_requests = 100
    expected_total_records = num_requests * len(FINANCIAL_ENDPOINTS)
    
    print(f"\nTest Configuration:")
    print(f"  - Concurrent Requests: {num_requests}")
    print(f"  - Financial Endpoints: {len(FINANCIAL_ENDPOINTS)}")
    print(f"  - Expected Records: {expected_total_records}")
    print(f"  - Using: asyncio + ThreadPoolExecutor")
    print()
    
    start_time = time.time()
    
    # Run benchmark
    results = await run_benchmark(num_requests=num_requests)
    
    end_time = time.time()
    
    # Print detailed results
    print_benchmark_results(results)
    
    # Additional verification
    print("VERIFICATION CHECKS:")
    print("-" * 40)
    
    checks_passed = 0
    total_checks = 5
    
    # Check 1: Zero data loss
    if results['data_loss'] == 0:
        print("✅ Check 1: Zero data loss - PASSED")
        checks_passed += 1
    else:
        print(f"❌ Check 1: Zero data loss - FAILED (loss: {results['data_loss']})")
    
    # Check 2: All records stored
    if results['total_stored'] == expected_total_records:
        print("✅ Check 2: All records stored - PASSED")
        checks_passed += 1
    else:
        print(f"❌ Check 2: All records stored - FAILED (stored: {results['total_stored']}, expected: {expected_total_records})")
    
    # Check 3: Success rate >= 100%
    if results['success_rate'] >= 100:
        print("✅ Check 3: Success rate >= 100% - PASSED")
        checks_passed += 1
    else:
        print(f"❌ Check 3: Success rate >= 100% - FAILED (rate: {results['success_rate']:.2f}%)")
    
    # Check 4: Reasonable execution time (< 30 seconds)
    if results['elapsed_time_seconds'] < 30:
        print(f"✅ Check 4: Execution time < 30s - PASSED ({results['elapsed_time_seconds']:.3f}s)")
        checks_passed += 1
    else:
        print(f"❌ Check 4: Execution time < 30s - FAILED ({results['elapsed_time_seconds']:.3f}s)")
    
    # Check 5: No exceptions during processing
    if results['total_received'] == results['total_stored'] + results['duplicates']:
        print("✅ Check 5: No processing errors - PASSED")
        checks_passed += 1
    else:
        print(f"❌ Check 5: No processing errors - FAILED")
    
    print("-" * 40)
    print(f"Checks Passed: {checks_passed}/{total_checks}")
    
    # Final verdict
    test_passed = checks_passed == total_checks and results['zero_data_loss']
    
    print("\n" + "="*70)
    if test_passed:
        print("🎉 BENCHMARK TEST PASSED!")
        print("Zero data loss confirmed under 100 concurrent requests.")
    else:
        print("💥 BENCHMARK TEST FAILED!")
        print("Data loss or errors detected.")
    print("="*70 + "\n")
    
    return {
        "test_passed": test_passed,
        "checks_passed": checks_passed,
        "total_checks": total_checks,
        "benchmark_results": results
    }


def main():
    """Main entry point for benchmark test."""
    try:
        # Run async benchmark
        test_results = asyncio.run(run_comprehensive_benchmark())
        
        # Exit with appropriate code
        if test_results["test_passed"]:
            print("Exit Code: 0 (SUCCESS)")
            return 0
        else:
            print("Exit Code: 1 (FAILURE)")
            return 1
            
    except Exception as e:
        print(f"\n❌ CRITICAL ERROR: {e}")
        import traceback
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    exit_code = main()
    sys.exit(exit_code)
