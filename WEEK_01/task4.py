
# user = ["abdullah", "ali", "asad"]

# accept = []
# reject = 0

# for name in user:
#     name = name.strip().lower()

#     if name not in accept:
#         accept.append(name)

# total = int(input("How many usernames do you want to register? "))

# for i in range(total):

#     name = input(f"Enter username {i+1}: ")

#     name = name.strip().lower()

#     if name == "":
#         print("Rejected: Empty username")
#         reject += 1

#     elif name in accept:
#         print("Rejected: Duplicate username")
#         reject += 1

#     else:
#         accept.append(name)
#         print("Accepted:", name)
# print("Registered usernames:", accept)
# print("Total accepted:", len(accept) - len(user))
# print("Total rejected:", reject)
            
               #Task 2

quota = 100
requests = [30, 50, 10, 50]

accepted = 0
rejected = 0

for cost in requests:
    if cost <= quota:
        accepted += 1
        quota -= cost
    else:
        rejected += 1
        print(f"Error: Request cost {cost} exceeds remaining quota!")

print("Accepted:", accepted)
print("Rejected:", rejected)
print("Remaining quota:", quota)


