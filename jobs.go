package main

import "errors"

func isPrime(n int) bool {
	if n < 2 {
		return false
	}
	for i := 2; i*i <= n; i++ {
		if n%i == 0 {
			return false
		}
	}
	return true
}

func primeCalculation(start, end int) []int {
	primes := []int{}
	for i := start; i <= end; i++ {
		if isPrime(i) {
			primes = append(primes, i)
		}
	}
	return primes
}

func primeCheck(n int) bool {
	return isPrime(n)
}

func factorization(n int) ([]int, error) {
	if n < 2 {
		return nil, errors.New("cannot factorize a number below 2")
	}
	factors := []int{}
	for i := 2; i*i <= n; i++ {
		for n%i == 0 {
			factors = append(factors, i)
			n /= i
		}
	}
	if n > 1 {
		factors = append(factors, n)
	}
	return factors, nil
}

func fibonacci(n int) []int {
	if n > 1000 {
		n = 1000
	}
	nums := []int{}
	a, b := 0, 1
	for i := 0; i < n; i++ {
		nums = append(nums, a)
		a, b = b, a+b
	}
	return nums
}

func knownType(t string) bool {
	switch t {
	case "prime_calculation", "prime_check", "factorization", "fibonacci":
		return true
	}
	return false
}

func runJob(t Task) (interface{}, error) {
	switch t.Type {
	case "prime_calculation":
		return primeCalculation(t.Payload.Start, t.Payload.End), nil
	case "prime_check":
		return primeCheck(t.Payload.End), nil
	case "factorization":
		factors, err := factorization(t.Payload.End)
		return factors, err
	case "fibonacci":
		return fibonacci(t.Payload.End), nil
	}
	return nil, errors.New("unknown task type")
}
