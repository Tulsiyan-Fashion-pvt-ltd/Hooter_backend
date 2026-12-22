import re



class Format:
    """
    Format string into `natural`, `snake_case` and `camel_case`
    """
    def __init__(self, text):
        self.text = text


    def natural(self):
        return self.text[0].upper() + self.text[1:len(self.text)] if self.text else None


    def snake_case(self):
        if not self.text:
            return None
        
        s = re.sub(r'([a-z0-9])([A-Z])|([A-Z]+)([A-Z][a-z])|[\s-]+', r'\1\3_\2\4', self.text.strip())
        return s.lower() 


    def camel_case(self):
        if not self.text:
            return None
            
        # Split PascalCase/camelCase words first so existing casing isn't lost
        s = re.sub(r'([a-z0-9])([A-Z])|([A-Z]+)([A-Z][a-z])', r'\1\3 \2\4', self.text.strip())
        # Lowercase everything, then capitalize characters after spaces, underscores, or hyphens
        s = re.sub(r'[\s_-]+([a-zA-Z0-9])', lambda m: m.group(1).upper(), s.lower())
        return s