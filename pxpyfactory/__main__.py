from .main import PXMain

def go():
    print('\n-- start pxPyFactory --', flush=True)
    px_main = PXMain()
    px_main.run()
    print('-- stop  pxPyFactory --\n', flush=True)

if __name__ == "__main__":
    go()
