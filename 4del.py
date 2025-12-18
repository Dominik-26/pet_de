def foo():
    for i in range(1, 10):
        value = [str(i)] * i # ['1']*1 ['2']*2 -> ['2', '2']
        value = "".join(value) # ['122334444555'] -> '22'
        yield value
p = set(i for i in foo())
print(p) # 1 22 333 444