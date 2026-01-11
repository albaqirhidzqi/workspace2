# perhitungan_persegi.py
import pendulum

def hitung_persegi(**kwargs):
    """
    Menghitung luas dan keliling persegi dengan sisi dari hari ini.
    """
    # Get the date from the `ds` key, which is a common way to get it from kwargs
    date_string = kwargs['ds']
    # Use pendulum to parse the date string and get the day
    execution_date = pendulum.parse(date_string)
    today = execution_date.day
    
    sisi = int(today)
    
    luas_persegi = sisi * sisi
    keliling_persegi = 4 * sisi
    
    print(f"Luas persegi dengan sisi {sisi} adalah {luas_persegi}")
    print(f"Keliling persegi dengan sisi {sisi} adalah {keliling_persegi}")
    
    # Mengembalikan data, yang akan didorong ke XCom
    return {
        "sisi": sisi,
        "luas_persegi": luas_persegi,
        "keliling_persegi": keliling_persegi
    }