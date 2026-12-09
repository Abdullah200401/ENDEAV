def count_divisible(numbers, k):
    if k == 0:
        raise ValueError("k cannot be zero")

    count = 0
    for num in numbers:
        if num % k == 0:
            count = count + 1

    return count

if __name__ == "__main__":
    print(count_divisible([10, -5, 0, 3, 10], 5))