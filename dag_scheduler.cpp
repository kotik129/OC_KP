#include <iostream>
#include <fstream>
#include <sstream>
#include <vector>
#include <map>
#include <set>
#include <string>
#include <queue>
#include <algorithm>
#include <thread>
#include <chrono>
#include <atomic>
#include <mutex>

struct Job {
    int id;
    std::string name;
    std::vector<int> depends_on; 
    std::vector<int> next;       
    bool fail_simulation = false;
    bool completed = false;
};

class DAGScheduler {
private:
    std::map<int, Job> jobs;
    std::atomic<bool> abort_flag{false};
    std::mutex mtx;

    std::string trim(const std::string& str) {
        size_t first = str.find_first_not_of(" \t\r\n");
        if (std::string::npos == first) return "";
        size_t last = str.find_last_not_of(" \t\r\n");
        return str.substr(first, (last - first + 1));
    }

    std::vector<int> parseList(const std::string& str) {
        std::vector<int> res;
        std::stringstream ss(str);
        std::string item;
        while (std::getline(ss, item, ',')) {
            item = trim(item);
            if (!item.empty()) res.push_back(std::stoi(item));
        }
        return res;
    }

public:
    bool loadFromINI(const std::string& filename) {
        std::ifstream file(filename);
        if (!file.is_open()) {
            std::cerr << "Ошибка: не удалось открыть файл " << filename << std::endl;
            return false;
        }

        std::string line, current_section;
        while (std::getline(file, line)) {
            line = trim(line);
            if (line.empty() || line[0] == ';' || line[0] == '#') continue;

            if (line.front() == '[' && line.back() == ']') {
                current_section = line.substr(1, line.size() - 2);
                if (current_section.rfind("job_", 0) == 0) {
                    int id = std::stoi(current_section.substr(4));
                    jobs[id].id = id;
                }
            } else {
                size_t pos = line.find('=');
                if (pos != std::string::npos && current_section.rfind("job_", 0) == 0) {
                    int id = std::stoi(current_section.substr(4));
                    std::string key = trim(line.substr(0, pos));
                    std::string val = trim(line.substr(pos + 1));

                    if (key == "name") jobs[id].name = val;
                    else if (key == "depends_on") jobs[id].depends_on = parseList(val);
                    else if (key == "fail") jobs[id].fail_simulation = (val == "true" || val == "1");
                }
            }
        }

        for (auto& [id, job] : jobs) {
            for (int dep : job.depends_on) {
                if (jobs.find(dep) == jobs.end()) {
                    std::cerr << "Ошибка: Джоба " << id << " зависит от несуществующей " << dep << std::endl;
                    return false;
                }
                jobs[dep].next.push_back(id);
            }
        }
        return true;
    }

bool validateDAG() {
    if (jobs.empty()) {
        std::cerr << "Ошибка: граф пуст." << std::endl;
        return false;
    }

    std::map<int, int> in_degree;
    for (auto& [id, job] : jobs) in_degree[id] = job.depends_on.size();

    std::queue<int> q;
    for (auto& [id, deg] : in_degree)
        if (deg == 0) q.push(id);

    int visited = 0;
    while (!q.empty()) {
        int u = q.front(); q.pop();
        visited++;
        for (int v : jobs[u].next)
            if (--in_degree[v] == 0) q.push(v);
    }
    if (visited != (int)jobs.size()) {
        std::cerr << "Ошибка: обнаружен цикл в графе!" << std::endl;
        return false;
    }

    std::vector<int> start_jobs, end_jobs;
    for (auto& [id, job] : jobs) {
        if (job.depends_on.empty()) start_jobs.push_back(id);
        if (job.next.empty())      end_jobs.push_back(id);
    }
    if (start_jobs.empty()) {
        std::cerr << "Ошибка: отсутствуют стартовые джобы." << std::endl;
        return false;
    }
    if (end_jobs.empty()) {
        std::cerr << "Ошибка: отсутствуют завершающие джобы." << std::endl;
        return false;
    }

    std::cout << "Стартовые джобы: ";
    for (int id : start_jobs) std::cout << id << " ";
    std::cout << "\nЗавершающие джобы: ";
    for (int id : end_jobs) std::cout << id << " ";
    std::cout << std::endl;

    std::set<int> connected;
    std::queue<int> bfs;
    bfs.push(start_jobs[0]);
    while (!bfs.empty()) {
        int u = bfs.front(); bfs.pop();
        if (connected.count(u)) continue;
        connected.insert(u);
        for (int v : jobs[u].next)       bfs.push(v);
        for (int v : jobs[u].depends_on) bfs.push(v);
    }
    if (connected.size() != jobs.size()) {
        std::cerr << "Ошибка: граф не является связным!" << std::endl;
        return false;
    }

    std::cout << "Проверка DAG пройдена успешно!" << std::endl;
    return true;
}

    void execute() {
        std::cout << "\n--- Запуск выполнения DAG ---" << std::endl;

        std::map<int, int> remaining_deps;
        std::queue<int> ready_queue;

        for (auto& [id, job] : jobs) {
            remaining_deps[id] = job.depends_on.size();
            if (remaining_deps[id] == 0) ready_queue.push(id);
        }

        int completed_count = 0;
        int total_jobs = jobs.size();

        while (!ready_queue.empty() && !abort_flag) {
            int current_id = ready_queue.front();
            ready_queue.pop();

            Job& job = jobs[current_id];
            std::cout << "[START] Джоба " << job.id << " (" << job.name << ")" << std::endl;
            
            std::this_thread::sleep_for(std::chrono::milliseconds(500));

            if (job.fail_simulation) {
                std::cout << "[ERROR] Джоба " << job.id << " (" << job.name << ") завершилась с ошибкой!" << std::endl;
                abort_flag = true;
                std::cout << "[ABORT] Прерывание всего DAG и запущенных джоб..." << std::endl;
                break;
            }

            std::cout << "[DONE]  Джоба " << job.id << " (" << job.name << ") успешно завершена." << std::endl;
            job.completed = true;
            completed_count++;

            for (int next_id : job.next) {
                if (--remaining_deps[next_id] == 0) {
                    ready_queue.push(next_id);
                }
            }
        }

        if (abort_flag) {
            std::cout << "Выполнение остановлено из-за ошибки. Завершено джоб: " << completed_count << "/" << total_jobs << std::endl;
        } else {
            std::cout << "Все джобы (" << completed_count << "/" << total_jobs << ") успешно выполнены!" << std::endl;
        }
    }
};

int main() {
    DAGScheduler scheduler;

    if (!scheduler.loadFromINI("dag.ini")) return 1;
    if (!scheduler.validateDAG()) return 1;

    scheduler.execute();
    return 0;
}