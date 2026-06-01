import re
import sys

def check_references(file_path):
    with open(file_path, 'r', encoding='utf-8') as f:
        text = f.read()

    parts = re.split(r'\n参考文献\n', text)
    if len(parts) < 2:
        print("未找到'参考文献'部分")
        return
    
    main_body = parts[0]
    refs_section_full = parts[1]
    refs_section = re.split(r'\n致    谢\n', refs_section_full)[0]

    citations = re.findall(r'\[(\d+)\]', main_body)
    cited_numbers = set(int(num) for num in citations)
    
    ref_lines = [line.strip() for line in refs_section.split('\n') if line.strip()]
    num_references = len(ref_lines)
    
    print(f"正文中出现的引用标号: {sorted(list(cited_numbers))}")
    print(f"参考文献列表中的文献数量: {num_references}")
    
    missing_refs = [num for num in cited_numbers if num > num_references]
    if missing_refs:
        print(f"\n警告: 正文引用了不存在的文献标号: {missing_refs}")
    else:
        print("\n✅ 正文中的所有引用标号均未超出参考文献总数。")
    
    unused_refs = [i for i in range(1, num_references + 1) if i not in cited_numbers]
    if unused_refs:
        print(f"\n警告: 参考文献列表中有未在正文中引用的文献: {unused_refs}")
    else:
        print("\n✅ 参考文献列表中的所有文献都在正文中被引用了。")

if __name__ == '__main__':
    if len(sys.argv) > 1:
        check_references(sys.argv[1])
