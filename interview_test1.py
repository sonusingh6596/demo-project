from pandas.io.formats.format import return_docstring
print(" JAI SRI RAM")
# word= "sonunn"
# disc_sonu= {}
# for i in word:
#     if i in disc_sonu:
#         disc_sonu[i]+=1
#     else:
#         disc_sonu[i]=1
# print(disc_sonu)
# # ===========================================
#
# for i in range(len(word)):
#     if disc_sonu[word[i]]==1:
#         print("first non-repetitive charector :",word[i])
#
# # #sorting the attribute
# L= [2,4,6,8,2,10]
#
# n = len(L)
# for i in range(n):
#     min_ind= i
#     for j in range(i+1,n):
#         if L[i]<L[min_ind]:
#             min_ind=j
#     L[i],L[min_ind]=L[min_ind],L[i]
# print(L)
#
# #converting the intergers into deciamls
# import decimal
# def convertingintodecial(i):
#     if(i < 0):
#         print("number is negative")
#     else:
#         print(decimal.Decimal(i))
#         print((type(decimal.Decimal(i))))
# convertingintodecial(20)
# sonu= "sonu is my name"
# print(sonu[::-1])
# # counting the vowel in  words
# # counting the occurance of words
#
# text1 = "sonu is good boy SONU is good boy "
# ltext= text1.lower()
# dic= {}
# from collections import Counter
# text2 =text1.lower().split()
# word_count= Counter(text2)
# print(word_count)
# for wd in text2:
#     if wd in dic:
#         dic[wd]+=1
#     else:
#         dic[wd]=1
# print(dic)
#
# #converting the list into string
#
# s2= ["S","O","N","U"]
# st= "".join(s2)
# st =print(st)
#
# class test1:
#     def __int__(self):
#         self.a= 5
#
#     def f1(self):
#         self.b= 20
#
# t1 = test1()
# t1.f1()
#
# # creating the adding the of two number without using the + sing
#
# def add_num(num1,num2):
#     while num2!=0:
#         data= num1&num2
#         num1=num2^num1
#         num2=data<<1
#     return num1
#
# print(add_num(2,10))

# odd_number= [x for x in range(1,100) if x%2==0]
# print(odd_number)
#
# import re
# name= "sonuismylif1122e"
# digitcount= re.sub("[^0-9]","",name)
# print(len(digitcount))
#
# def count_vowels(word):
#     vowels = [ ' a' , 'e ' , 'i' , ' o ' , ' u ' ]
#     count = 0
#     for character in word:
#         if character in vowels:
#             count += 1
#     return count
#
# so= "I am name sonu"
# i=0
# while so[i]!="n":
#     print(so[i], end="")
#         i+1


# Find the common alphabats in both the word.

# W1 = input(" enter the first word")
# W2= input("Enter the second Word")
# uW= set(W1)
# uw2= set(W2)
# final= uW & uw2
# f2 = set(final)
# print(f2)


#  find the dubplicates of WOrds

# def dublicates1(str):
#
#     split_string = str.lower().split(" ")
#     output = {}
#     for i in split_string:
#         if i in output:
#             output[i]+=1
#         else:
#             output[i]=1
#     return output
#
# print(dublicates1("sonu good man good lives well"))


# Conver the list in docnary

# def list_to_dic():
#     # key= [1,2,3,4,5]
#     value = {1: 'one', 2: 'two', 3: 'Three', 4: 'four', 5: 'Five'}
#     for i in value.items():
#         print(i)
#
# list_to_dic().


import pandas as py
import numpy as np

df = py.read_csv("D:/Sonu Study Meterials/CSV test file/retail_quality_issue.csv")
order=py.read_csv("D:/Sonu Study Meterials/CSV test file/raw_sales_orders.csv")
# 'Invoice', 'StockCode', 'Description', 'Quantity', 'InvoiceDate',
#        'Price', 'Customer ID', 'Country'],
#       dtype='object')
#
# df1 = df[df["Invoice"].isnull()].count()
#
# print(df1)
#
# df1 = df[df.duplicated("Invoice")].count()
# df.merge(
#     order,how="left",
#     on="c",
#     indicator=True
# )

df1 =set(df.columns)

print(df1)





























