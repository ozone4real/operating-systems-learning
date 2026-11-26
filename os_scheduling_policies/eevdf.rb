# Demonstration of the Earliest Eligible Virtual Deadline First (EEVDF) scheduling algorithm (https://www.cs.unc.edu/~jeffay/papers/RTSS-96a.pdf).
# This algorithm succeeded the Linux Completely Fair Scheduler from Linux 6.

require("securerandom")
require("benchmark")

NICENESS_TO_WEIGHTS = {
  -20 => 88761,
  -19 => 71755,
  -18 => 56483,
  -17 => 46273,
  -16 => 36291,
  -15 => 29154,
  -14 => 23254,
  -13 => 18705,
  -12 => 14949,
  -11 => 11916,
  -10 => 9548,
  -9 => 7620,
  -8 => 6100,
  -7 => 4904,
  -6 => 3906,
  -5 => 3121,
  -4 => 2501,
  -3 => 1991,
  -2 => 1586,
  -1 => 1277,
  0 => 1024,
  1 => 820,
  2 => 655,
  3 => 526,
  4 => 423,
  5 => 335,
  6 => 272,
  7 => 215,
  8 => 172,
  9 => 137,
  10 => 110,
  11 => 87,
  12 => 70,
  13 => 56,
  14 => 45,
  15 => 36,
  16 => 29,
  17 => 23,
  18 => 18,
  19 => 15
}
class Job
  attr_reader(:id, :pid, :niceness, :weight, :ve, :vd)

  def initialize(work:, kernel:, weight:, ve:, vd:)
    @id = SecureRandom.hex
    @work = work
    @kernel = kernel
    @status = "pending"
    @weight = weight
    @ve = ve
    @vd = vd
  end

  def pause
    Process.kill("STOP", pid)
    @status = "paused"
  end

  def finished?
    @waiter && !@waiter.status
  end

  def status
    return "finished" if finished?
    @status
  end

  def paused?
    @status == "paused"
  end

  def running?
    @status == "running"
  end

  def pending?
    @status == "pending"
  end

  def eql?(job)
    job.is_a?(Job) && id == job.id
  end

  def hash
    id.hash
  end

  def run
    if pending?
      @pid = fork { @work.call(@kernel) }
      @waiter = Process.detach(@pid)
    else
      return if finished?
      return if running?

      Process.kill("CONT", pid)
    end
    @status = "running"
  end

  def increment_ve(by)
    @ve += by
  end

  def set_vd(to)
    @vd = to
  end
end

class EEVDFKernel
  TIME_SLICE = 0.003 # 3ms
  class SysCalls
    SYSCALL_BYTE = "s"

    def initialize(channel)
      @channel = channel
    end

    def make_sys_call
      @channel.puts(SYSCALL_BYTE)
      sleep(0.0001)
    end
  end

  def initialize
    @mutex = Mutex.new
    @vclock = 0
    @rd, @wr = IO.pipe
    @sys_calls = SysCalls.new(@wr)
    @jobs_list = Set.new
  end

  def start
    loop do
      job = context_switch
      next sleep(TIME_SLICE) unless job
      read = nil
      time_spent = Benchmark.realtime do
        read = @rd.wait_readable(TIME_SLICE)
      end

      @rd.gets if read

      if job.finished?
        remove_job(job)
        next
      end

      increment_timers(job, time_spent)

      next if @jobs_list.size <= 1

      job.pause
      # read again from pipe in case syscall was made between previous read and job pause
      @rd.wait_readable(0).then { it.gets if it } 
      puts("Ran job #{job.pid} for #{time_spent}")
    end
  end

  def add_job(niceness, &work)
    ve = @vclock
    weight = NICENESS_TO_WEIGHTS[niceness]
    vd = ve + (TIME_SLICE/weight.to_f)
    @mutex.synchronize do
      @jobs_list.add(Job.new(work:, weight:, ve:, vd:, kernel: @sys_calls))
    end
  end

  private

  def lag(job)
    job.weight * (@vclock - job.ve)
  end

  def remove_job(job)
    @mutex.synchronize do
      @jobs_list.delete(job)
      increment_vclock(job, lag(job))
    end
  end

  def context_switch
    job = @mutex.synchronize { @jobs_list.sort_by(&:vd).find { it.ve <= @vclock }}
    return unless job
    job.run
    job
  end

  def increment_vclock(job, time)
    @vclock += time/total_weight.to_f
  end

  def increment_timers(job, time)
    increment_vclock(job, time)
    job.increment_ve(time/job.weight.to_f)
    job.set_vd(job.ve + (TIME_SLICE/job.weight.to_f))
  end

  def total_weight
    @jobs_list.reject(&:finished?).sum(&:weight)
  end
end

my_kernel = EEVDFKernel.new

producer_thread = Thread.new do
  my_kernel.add_job(-5) do |_kernel|
    loop do
    end
  end

  my_kernel.add_job(19) do |_kernel|
    loop do
    end
  end

  my_kernel.add_job(0) do |_kernel|
    loop do
    end
  end

  sleep(50)

  my_kernel.add_job(-10) do |_kernel|
    loop do
    end
  end

  my_kernel.add_job(-5) do |kernel|
    1.upto(10000) do
      sleep(0.001)
      kernel.make_sys_call if(rand < 0.1)
    end
  end
end


my_kernel.start
producer_thread.join