
num = 24
count = 0
for i in range(1,num+1):
    if(num%i==0):
        count = count +1

if(count==2):
    print("Number is prime")
else:
    print("number is not prime")
#
# num= 275345
# orinal_number = num
# rev = 0
# rem = 0
#
# while(num!=0):
#     rem = num%10
#     rev = rev*10+rem
#     num = num//10
#
# print("the revarse is number: ",rev)
# num = 656
# rem = 0
# count = 0
# sumofnumber =0
# while(num!=0):
#     rem = num%10
#     sumofnumber= sumofnumber+rem
#     num = num//10
#
# print(sumofnumber)
# #Swapping the numbers without using thrid veriable
#
# a = 20
# b = 10
#
# a =a^b
# b =a^b
# a =a^b
#
# print(a)
# print(b)
# Maximan number present in list
#
# mylist = [20,30,500,40,70,80,90,200,50,400,1,3]
#
# max_num = mylist[1]
#
# for i in range(1,len(mylist)):
#     if(max_num<mylist[i]):
#         max_num = mylist[i]
# print(max_num)
# # Minimam number present in list

# mylist = [20,30,500,40,70,80,90,200,50,400,1,3]
#
# Min_num = mylist[1]
#
# for i in range(1,len(mylist)):
#     if(Min_num>mylist[i]):
#         Min_num = mylist[i]
# print(Min_num)

#what palindromes number list and nth palindrome
# count = 0
# n = 6
# my_list = [444,343,656,355,643,344,455,77,65,88,45,555,666,414]
# for i in range(0,len(my_list)):
#     rem = 0
#     rev = 0
#     num = my_list[i]
#     temp = num
#     while num!=0:
#         rem = num%10
#         rev =rev*10+rem
#         num=num//10
#     if temp==rev:
#         count = count + 1
#     if count==n:
#         print("your",n,"th peridrom number is : ", rev)

#4)find prime number in given list and nth prime
# count = 0
# ncount = 0
# n = 1
# for i in range(1,100):
#     count = 0
#     for j in range(1,i+1):
#         if(i%j==0):
#             count = count + 1
#
#     if(count==2):
#         ncount = ncount+1
#         if(ncount==n):
#             print("your",n,"th prime number is ", i)

# 5)find the second-highest number in list:

# mylist = [20,50,60,70,100,7,3,6,67,75]
# Length = len(mylist)
# for i in range(0,Length):
#     for j in range(0,Length):
#         if mylist[i]>mylist[j]:
#             mylist[i]=mylist[i]^mylist[j]
#             mylist[j]=mylist[i]^mylist[j]
#             mylist[i]=mylist[i]^mylist[j]
#
# print(mylist[1])

mylist = [20,50,60,70,100,7,3,6,67,75]

n = len(mylist)
f = 0
l = n-1

for i in range(0,):
    mylist[f]=mylist[f]^mylist[l]
    mylist[l]=mylist[f]^mylist[l]
    mylist[f]=mylist[f]^mylist[l]
    f = f +1
    l = l -1
for j in range(0,len(mylist)):
    print(mylist[j])