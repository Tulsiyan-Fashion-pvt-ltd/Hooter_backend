import uuid
import datetime
import re
    

# class handling all the validating
class Validate:

    @staticmethod
    def email(mail):
        mail_id = mail
        regex_expression = r'^[A-Za-z0-9]+([._%+-]?[A-Za-z0-9]+)*@[A-Za-z0-9-]+(\.[A-Za-z]{2,})+$'
        if re.match(regex_expression, mail_id):
            return True
        else: 
            return False
        
    @staticmethod
    def in_phone_num(phone_number):

        regex = r'^\d{10}$'
        if re.fullmatch(regex, phone_number.strip()):  #checking the phonenumber by removing the whitespace in case
            return True                             #the number is something like +91 xxxxxxxxxx
        else:
            return False


# creating additional package of almost repeatative tasks
class Helper:
    @staticmethod
    def date():
        date = str(datetime.datetime.now().date())
        return date

    @staticmethod
    def time():
        time = str(datetime.datetime.now().strftime('%H:%M:%S'))
        return time
    
    

class Payload:
    """if you want to check if the current payload is valid or not
    create a list of expected payloads
    and pass the json response payload of the request here
    """

    @staticmethod
    def check_required_payload(payload: dict, necessary_keys: list):
        """Checks the required keys in the given payload
        
        Args:
            payload: 
                dict object with keys and values
            neccessary_keys:
                array of required keys
                
        Returns:
            True:
                if the required keys are available
            False:
                if the required kes are not available
        """
        return (
            all(key in payload and payload[key] is not None for key in necessary_keys)
        )

    @staticmethod
    def check_accepted_payload(payload: dict, accepted_keys: list) -> bool:
        """Checks the accepted keys in the given payload
            
            Args:
                payload: 
                    dict object with keys and values
                accepted_keys:
                    array of accepted keys
                    
            Returns:
                True:
                    if all the keys are acceptable
                False:
                    if the any of the keys are not acceptable
            """
        return all((key in accepted_keys for key in payload))

    

class Model:
    @staticmethod
    def not_null_optional_key(value: any) -> any:
        if value is None or value.strip() == '':
            raise ValueError('Value can not be empty')

        return value



if __name__ == "__main__":
    print()