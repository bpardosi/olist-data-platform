import ast

def read_txt(filepath):
    
    my_file = open(filepath, "r")
    data = my_file.read()
    data_into_list = data.split("\n")
    my_file.close()
    
    return data_into_list

def read_txt_tuple(filepath):
    list_data = []
    with open(filepath, 'r') as file:
        content = file.readlines()
        
    for cont in content:
        tuple_list = ast.literal_eval(str(cont))
        list_data.append(tuple_list)
        
    return list_data
